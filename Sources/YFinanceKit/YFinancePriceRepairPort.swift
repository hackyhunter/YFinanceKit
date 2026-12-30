import Foundation

/// Conservative, offline helpers shared by daily history reconstruction and repairs.
enum YFPriceRepairPort {
    static func isBlank(_ bar: YFHistoryBar) -> Bool {
        [bar.open, bar.high, bar.low, bar.close, bar.adjustedClose].allSatisfy { $0 == nil || $0 == 0 }
            && (bar.volume ?? 0) == 0
    }

    private static func positive(_ value: Double?) -> Double? {
        guard let value, value.isFinite, value > 0 else { return nil }
        return value
    }

    static func lastAdjustmentRatio(_ bars: [YFHistoryBar]) -> Double? {
        for bar in bars.reversed() {
            guard let close = positive(bar.close), let adjusted = positive(bar.adjustedClose) else { continue }
            if let ratio = positive(adjusted / close) { return ratio }
        }
        return nil
    }

    // Small, non-round splits are only applied if same-regime calibration
    // samples support the exact corporate-action product rather than identity.
    static func confirmedSplitScale(samples: [Double], splits: [Double?]) -> Double? {
        guard !splits.isEmpty else { return nil }
        var factor = 1.0
        for raw in splits {
            guard let ratio = positive(raw) else { return nil }
            factor /= ratio
            guard factor.isFinite, factor > 0 else { return nil }
        }
        let valid = samples.compactMap { positive($0) }
        guard valid.count >= 2 else { return nil }
        let separation = abs(factor - 1) / max(factor, 1)
        let tolerance = min(0.03, separation / 3)
        guard tolerance > 0.000001 else { return nil }
        let exactVotes = valid.filter { abs($0 / factor - 1) <= tolerance }.count
        let identityVotes = valid.filter { abs($0 - 1) <= tolerance }.count
        let majority = max(2, valid.count / 2 + 1)
        if exactVotes >= majority { return factor }
        if identityVotes >= majority { return 1 }
        return nil
    }

    private static func day(_ date: Date, _ calendar: Calendar) -> Int {
        let parts = calendar.dateComponents([.year, .month, .day], from: date)
        return (parts.year ?? 0) * 10_000 + (parts.month ?? 0) * 100 + (parts.day ?? 0)
    }

    // Match local calendar dates, not instants: FX and dividend feeds may
    // use different exchanges/time zones. No future-rate substitution.
    static func fxRates(for dates: [Date], dividendCalendar: Calendar,
                        rates: [YFHistoryBar], rateCalendar: Calendar) -> [Int: Double] {
        let sortedRates = rates.sorted { $0.date < $1.date }.compactMap { bar -> (Int, Double)? in
            guard let close = positive(bar.close) else { return nil }
            return (day(bar.date, rateCalendar), close)
        }
        let targetDays = Set(dates.map { day($0, dividendCalendar) }).sorted()
        var result: [Int: Double] = [:]
        var cursor = 0
        var last: Double?
        for target in targetDays {
            while cursor < sortedRates.count, sortedRates[cursor].0 <= target {
                last = sortedRates[cursor].1
                cursor += 1
            }
            if let last { result[target] = last }
        }
        return result
    }

    // Fill from a reliable adjustment in the same ex-distribution segment first.
    // Only cross an ex-date if we have a known positive cash distribution, its
    // currency agrees, and the preceding close makes the implied factor valid.
    // Unknown, conflicting or split-era anchors are left missing.
    static func fillMissingAdjustedClose(bars: [YFHistoryBar], events: [YFHistoryEvent],
                                         currency: String?, calendar: Calendar) -> [YFHistoryBar] {
        guard !bars.isEmpty else { return bars }
        let sorted = bars.sorted { $0.date < $1.date }
        let actions = events.filter { $0.kind == .dividend || $0.kind == .capitalGain || $0.kind == .split }
            .sorted { $0.date < $1.date }
        var segments: [[Int]] = [[]]
        // Boundary factor: ratio before the distribution = ratio after * factor.
        var factors: [Double?] = []
        var eventIndex = 0
        for i in sorted.indices {
            let currentDay = day(sorted[i].date, calendar)
            var crossed: [YFHistoryEvent] = []
            while eventIndex < actions.count, day(actions[eventIndex].date, calendar) <= currentDay {
                if i > 0, day(actions[eventIndex].date, calendar) > day(sorted[i - 1].date, calendar) {
                    crossed.append(actions[eventIndex])
                }
                eventIndex += 1
            }
            if !crossed.isEmpty {
                var amount = 0.0
                var valid = true
                for action in crossed {
                    if action.kind == .split { valid = false; break }
                    if let raw = action.raw.objectValue?["currency"]?.stringValue, raw != currency { valid = false; break }
                    guard let value = positive(action.value) else { valid = false; break }
                    amount += value
                }
                if valid, let priorClose = positive(sorted[i - 1].close), amount < priorClose {
                    factors.append(positive(1 - amount / priorClose))
                } else { factors.append(nil) }
                segments.append([])
            }
            segments[segments.count - 1].append(i)
        }

        var anchors = segments.map { indices -> Double? in
            let samples = indices.compactMap { i -> Double? in
                let bar = sorted[i]
                guard let close = positive(bar.close), let adjusted = positive(bar.adjustedClose),
                      let low = positive(bar.low), let high = positive(bar.high), low <= close, close <= high else { return nil }
                return positive(adjusted / close)
            }.sorted()
            guard !samples.isEmpty else { return nil }
            let center = samples[samples.count / 2]
            // Inconsistent provider values are not a reliable adjustment anchor.
            guard samples.allSatisfy({ abs($0 / center - 1) < 0.005 }) else { return nil }
            return center
        }
        // Only fill segments lacking *all* valid adjusted-close observations;
        // don't cross a segment with contradictory provider anchors.
        let canInfer = segments.map { indices in
            !indices.contains { positive(sorted[$0].adjustedClose) != nil }
        }
        if segments.count > 1 {
            for i in stride(from: segments.count - 2, through: 0, by: -1) where anchors[i] == nil && canInfer[i] {
                if let next = anchors[i + 1], let factor = factors[i] {
                    anchors[i] = positive(next * factor)
                }
            }
            for i in 1..<segments.count where anchors[i] == nil && canInfer[i] {
                if let previous = anchors[i - 1], let factor = factors[i - 1], let value = positive(previous / factor), value <= 1.000001 {
                    anchors[i] = value
                }
            }
        }
        var result = sorted
        for (segment, indices) in segments.enumerated() {
            guard let ratio = anchors[segment] else { continue }
            for i in indices {
                let bar = sorted[i]
                guard bar.adjustedClose == nil || bar.adjustedClose == 0,
                      let close = positive(bar.close), let adjusted = positive(close * ratio) else { continue }
                result[i] = YFHistoryBar(date: bar.date, open: bar.open, high: bar.high, low: bar.low,
                                        close: bar.close, adjustedClose: adjusted, volume: bar.volume, repaired: true)
            }
        }
        return result
    }
}
