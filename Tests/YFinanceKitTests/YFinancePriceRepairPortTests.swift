import Foundation
import XCTest
@testable import YFinanceKit

final class YFinancePriceRepairPortTests: XCTestCase {
    private let utc = Calendar(identifier: .gregorian)
    private func calendar(_ zone: String) -> Calendar {
        var result = utc
        result.timeZone = TimeZone(identifier: zone)!
        return result
    }
    private func date(_ year: Int, _ month: Int, _ day: Int, _ zone: String = "UTC") -> Date {
        calendar(zone).date(from: DateComponents(year: year, month: month, day: day, hour: 12))!
    }
    private func bar(_ date: Date, _ close: Double?, _ adj: Double?, volume: Int? = 100) -> YFHistoryBar {
        YFHistoryBar(date: date, open: close, high: close.map { $0 + 1 }, low: close.map { $0 - 1 },
                     close: close, adjustedClose: adj, volume: volume)
    }
    private func event(_ date: Date, _ kind: YFHistoryEventKind, amount: Double?, currency: String = "USD") -> YFHistoryEvent {
        YFHistoryEvent(kind: kind, date: date, value: amount, ratio: nil, raw: .object(["currency": .string(currency)]))
    }
    func testSmallAndNonRoundSplitCalibration() {
        for split in [1.025, 1.1, 2.9827947, 4.0, 0.2] {
            let expected = 1 / split
            XCTAssertEqual(YFPriceRepairPort.confirmedSplitScale(samples: [expected, expected], splits: [split]) ?? 0, expected, accuracy: 1e-12)
            XCTAssertEqual(YFPriceRepairPort.confirmedSplitScale(samples: [1, 1], splits: [split]), 1)
        }
        XCTAssertEqual(YFPriceRepairPort.confirmedSplitScale(samples: [0.25, 0.25], splits: [2, 2]), 0.25)
        XCTAssertNil(YFPriceRepairPort.confirmedSplitScale(samples: [1, 0.5], splits: [2]))
        XCTAssertNil(YFPriceRepairPort.confirmedSplitScale(samples: [0.5], splits: [2]))
        XCTAssertNil(YFPriceRepairPort.confirmedSplitScale(samples: [0.5, 0.5], splits: [nil]))
    }
    func testHistoricalFXUsesLocalDayAndPriorRateButNeverFuture() {
        let rates = [bar(date(2024, 1, 5, "Europe/London"), 0.5, nil),
                     bar(date(2024, 1, 8, "Europe/London"), 0.6, nil),
                     bar(date(2024, 1, 9, "Europe/London"), 0.7, nil),
                     bar(date(2026, 12, 4, "Europe/London"), 0.9, nil)]
        let dates = [date(2023, 12, 1, "Asia/Hong_Kong"), date(2024, 1, 6, "Asia/Hong_Kong"), date(2024, 1, 9, "Asia/Hong_Kong")]
        let result = YFPriceRepairPort.fxRates(for: dates, dividendCalendar: calendar("Asia/Hong_Kong"), rates: rates, rateCalendar: calendar("Europe/London"))
        XCTAssertNil(result[20231201]); XCTAssertEqual(result[20240106], 0.5); XCTAssertEqual(result[20240109], 0.7)
    }
    func testMissingAdjCloseUsesSeparateExDateSegments() {
        let d1 = date(2024, 1, 1), d2 = date(2024, 1, 2), d3 = date(2024, 1, 3), d4 = date(2024, 1, 4)
        let original = [bar(d1, 10, 9), bar(d2, 10, nil), bar(d3, 9, nil), bar(d4, 10, 10)]
        let repaired = YFPriceRepairPort.fillMissingAdjustedClose(bars: original, events: [event(d3, .dividend, amount: 1)], currency: "USD", calendar: calendar("UTC"))
        XCTAssertEqual(repaired.map(\.adjustedClose), [9, 9, 9, 10]); XCTAssertEqual(repaired.map(\.close), original.map(\.close))
        XCTAssertEqual(repaired.map(\.repaired), [false, true, true, false])
    }
    func testMissingAdjCloseUsesCapitalGainsAndRejectsUnconvertedCash() {
        let d1 = date(2024, 1, 1), d2 = date(2024, 1, 2)
        let bars = [bar(d1, 10, 0), bar(d2, 8, 8)]
        let result = YFPriceRepairPort.fillMissingAdjustedClose(bars: bars, events: [event(d2, .dividend, amount: 1), event(d2, .capitalGain, amount: 1)], currency: "USD", calendar: calendar("UTC"))
        XCTAssertEqual(result[0].adjustedClose, 8)
        let unresolved = YFPriceRepairPort.fillMissingAdjustedClose(bars: bars, events: [event(d2, .dividend, amount: 1, currency: "EUR")], currency: "USD", calendar: calendar("UTC"))
        XCTAssertEqual(unresolved[0].adjustedClose, 0); XCTAssertFalse(unresolved[0].repaired)
        let impossible = YFPriceRepairPort.fillMissingAdjustedClose(bars: bars, events: [event(d2, .dividend, amount: 2000)], currency: "USD", calendar: calendar("UTC"))
        XCTAssertEqual(impossible[0].adjustedClose, 0)
    }
    func testFineRatioPreservesGoodCoarseClose() {
        let d = date(2024, 1, 1)
        let fine = [bar(d, 100, 90), bar(d.addingTimeInterval(14_400), 95, 85.5)]
        let ratio = YFPriceRepairPort.lastAdjustmentRatio(fine) ?? 0
        XCTAssertEqual(100 * ratio, 90, accuracy: 1e-12)
    }
    func testDailyBlankLiveProtectionViaHistory() async throws {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [PricePortURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: config))
        defer { PricePortURLProtocol.handler = nil }
        for (price, volume, expected) in [("null", "null", 200.0), ("0", "0", 200.0), ("210", "2100", 210.0)] {
            PricePortURLProtocol.handler = { request in
                let url = try XCTUnwrap(request.url)
                if url.host == "fc.yahoo.com" || url.path == "/v1/test/getcrumb" { return Self.response(url, "ok") }
                XCTAssertTrue(url.path.contains("/v8/finance/chart/"))
                return Self.response(url, """
                {"chart":{"error":null,"result":[{"meta":{"currency":"JPY","symbol":"TEST.T","exchangeTimezoneName":"Asia/Tokyo"},"timestamp":[1717340400,1717426800,1717452000],"indicators":{"quote":[{"open":[100,200,\(price)],"high":[100,200,\(price)],"low":[100,200,\(price)],"close":[100,200,\(price)],"volume":[1000,2000,\(volume)]}],"adjclose":[{"adjclose":[100,200,\(price)]}]}}]}}
                """)
            }
            let series = try await client.history(symbol: "TEST.T", range: .fiveDays, interval: .oneDay)
            XCTAssertEqual(series.bars.count, 2); XCTAssertEqual(series.bars.last?.close, expected)
            if expected == 200 { XCTAssertNil(series.meta.lastTrade) }
        }
    }
    func testDailyReconstructionRequestsRegularHoursAndCalibratesExactSmallSplit() async throws {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [PricePortURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: config))
        let cal = calendar("UTC")
        let first = cal.date(byAdding: .day, value: -10, to: cal.startOfDay(for: Date()))!
        let days = (0..<4).map { cal.date(byAdding: .day, value: $0, to: first)! }
        let coarse = [bar(days[0], 100, 100, volume: 1000), bar(days[1], nil, nil, volume: nil),
                      bar(days[2], 102, 102, volume: 1000), bar(days[3], 103, 103, volume: 1000)]
        let split = 1.025
        let fine = days.enumerated().map { i, date in
            let close = Double(100 + i) * (i < 3 ? split : 1)
            return bar(date.addingTimeInterval(15 * 3600), close, close, volume: i < 3 ? 976 : 1000)
        }
        let splitTime = Int(days[3].timeIntervalSince1970)
        let actions: [String: Any] = ["splits": [String(splitTime): ["date": splitTime, "numerator": 41, "denominator": 40, "splitRatio": "41/40"]]]
        let hourlyCalls = TestURLProtocolCounterState()
        PricePortURLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if url.host == "fc.yahoo.com" || url.path == "/v1/test/getcrumb" { return Self.response(url, "ok") }
            let q = URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems
            if q?.first(where: { $0.name == "interval" })?.value == "1h" {
                hourlyCalls.increment()
                XCTAssertEqual(q?.first(where: { $0.name == "includePrePost" })?.value, "false")
                return try Self.chart(url, bars: fine, currency: "USD", symbol: "TEST", prePost: true)
            }
            return try Self.chart(url, bars: coarse, currency: "USD", symbol: "TEST", prePost: true, events: actions)
        }
        defer { PricePortURLProtocol.handler = nil }
        let result = try await client.history(symbol: "TEST", range: .oneMonth, interval: .oneDay, repair: true, keepNa: true)
        XCTAssertGreaterThan(hourlyCalls.snapshot(), 0)
        XCTAssertEqual(result.bars.count, 4)
        XCTAssertEqual(result.bars[1].close ?? 0, 101, accuracy: 1e-9)
        XCTAssertEqual(result.bars[1].volume, 1000)
        XCTAssertTrue(result.bars[1].repaired)
        XCTAssertEqual(result.meta.hasPrePostMarketData, true)
    }

    func testDailyReconstructionRetainsExtraBarWhenTickerHasNoPrePostTrading() async throws {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [PricePortURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: config))
        let cal = calendar("UTC")
        let first = cal.date(byAdding: .day, value: -10, to: cal.startOfDay(for: Date()))!
        let days = (0..<3).map { cal.date(byAdding: .day, value: $0, to: first)! }
        let coarse = [bar(days[0], 100, 100, volume: 1000), bar(days[1], nil, nil, volume: nil), bar(days[2], 102, 102, volume: 1000)]
        let fine = days.enumerated().flatMap { i, d in
            [bar(d.addingTimeInterval(9 * 3600), Double(99 + i), Double(99 + i), volume: 800),
             bar(d.addingTimeInterval(13 * 3600), Double(100 + i), Double(100 + i), volume: 200)]
        }
        let hourlyCalls = TestURLProtocolCounterState()
        PricePortURLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if url.host == "fc.yahoo.com" || url.path == "/v1/test/getcrumb" { return Self.response(url, "ok") }
            let q = URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems
            if q?.first(where: { $0.name == "interval" })?.value == "1h" {
                hourlyCalls.increment()
                XCTAssertEqual(q?.first(where: { $0.name == "includePrePost" })?.value, "true")
                return try Self.chart(url, bars: fine, currency: "USD", symbol: "TEST", prePost: false)
            }
            return try Self.chart(url, bars: coarse, currency: "USD", symbol: "TEST", prePost: false)
        }
        defer { PricePortURLProtocol.handler = nil }
        let result = try await client.history(symbol: "TEST", range: .oneMonth, interval: .oneDay, repair: true, keepNa: true)
        XCTAssertGreaterThan(hourlyCalls.snapshot(), 0)
        XCTAssertEqual(result.bars[1].close, 101)
        XCTAssertEqual(result.bars[1].volume, 1000)
    }

    func testAllDailyAdjustedCloseMissingUsesHourlyRatioWithoutReplacingClose() async throws {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [PricePortURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: config))
        let cal = calendar("UTC")
        let first = cal.date(byAdding: .day, value: -10, to: cal.startOfDay(for: Date()))!
        let second = cal.date(byAdding: .day, value: 1, to: first)!
        let daily = [bar(first, 100, nil, volume: 1000), bar(second, 90, nil, volume: 1000)]
        let fine = [bar(first.addingTimeInterval(15 * 3600), 100, 90, volume: 1000),
                    bar(first.addingTimeInterval(19 * 3600), 95, 85.5, volume: 1),
                    bar(second.addingTimeInterval(15 * 3600), 90, 90, volume: 1000),
                    bar(second.addingTimeInterval(19 * 3600), 91, 91, volume: 1)]
        let hourlyCalls = TestURLProtocolCounterState()
        PricePortURLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if url.host == "fc.yahoo.com" || url.path == "/v1/test/getcrumb" { return Self.response(url, "ok") }
            let q = URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems
            if q?.first(where: { $0.name == "interval" })?.value == "1h" {
                hourlyCalls.increment()
                return try Self.chart(url, bars: fine, currency: "USD", symbol: "TEST", prePost: false)
            }
            return try Self.chart(url, bars: daily, currency: "USD", symbol: "TEST", prePost: false)
        }
        defer { PricePortURLProtocol.handler = nil }
        let result = try await client.history(symbol: "TEST", range: .oneMonth, interval: .oneDay, repair: true, keepNa: true)
        XCTAssertGreaterThan(hourlyCalls.snapshot(), 0)
        XCTAssertEqual(result.bars.map(\.close), [100, 90]); XCTAssertEqual(result.bars.map(\.adjustedClose), [90, 90]); XCTAssertTrue(result.bars.allSatisfy(\.repaired))
    }

    func testHistoricalDividendFXThroughHistory() async throws {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [PricePortURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: config))
        let dates = [date(2024, 1, 6), date(2024, 1, 9)]
        let bars = [bar(dates[0], 100, 100), bar(dates[1], 101, 101)]
        let dividendEvents = Dictionary(uniqueKeysWithValues: dates.map { d -> (String, [String: Any]) in
            let t = Int(d.timeIntervalSince1970)
            return (String(t), ["date": t, "amount": 1, "currency": "USD"])
        })
        let fxBars = [bar(date(2024, 1, 5), 0.5, nil), bar(date(2024, 1, 8), 0.6, nil), bar(date(2024, 1, 9), 0.7, nil)]
        PricePortURLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if url.host == "fc.yahoo.com" || url.path == "/v1/test/getcrumb" { return Self.response(url, "ok") }
            if url.path.hasSuffix("GBP=X") {
                let q = URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems
                XCTAssertNotNil(q?.first(where: { $0.name == "period1" }))
                XCTAssertNil(q?.first(where: { $0.name == "range" }))
                return try Self.chart(url, bars: fxBars, currency: "GBP", symbol: "GBP=X", prePost: false)
            }
            return try Self.chart(url, bars: bars, currency: "GBP", symbol: "TEST.L", prePost: false, events: ["dividends": dividendEvents])
        }
        defer { PricePortURLProtocol.handler = nil }
        let result = try await client.history(symbol: "TEST.L", range: .oneMonth, interval: .oneDay, repair: true)
        XCTAssertEqual(result.events.count, 2)
        // Price repair can infer other adjustments, but cannot relabel the FX source as today.
        XCTAssertEqual(result.events[0].raw.objectValue?["currency"]?.stringValue, "GBP")
        XCTAssertEqual(result.events[0].value ?? 0, 0.5, accuracy: 1e-9)
        XCTAssertEqual(result.events[1].value ?? 0, 0.7, accuracy: 1e-9)
    }

    private static func chart(_ url: URL, bars: [YFHistoryBar], currency: String, symbol: String,
                              prePost: Bool, events: [String: Any] = [:]) throws -> (HTTPURLResponse, Data) {
        func values<T>(_ key: KeyPath<YFHistoryBar, T?>) -> [Any] {
            bars.map { $0[keyPath: key].map { $0 as Any } ?? NSNull() }
        }
        let quote: [String: Any] = ["open": values(\.open), "high": values(\.high), "low": values(\.low),
                                    "close": values(\.close), "volume": values(\.volume)]
        let indicators: [String: Any] = ["quote": [quote], "adjclose": [["adjclose": values(\.adjustedClose)]]]
        let meta: [String: Any] = ["currency": currency, "symbol": symbol, "exchangeTimezoneName": "UTC", "hasPrePostMarketData": prePost]
        let chart: [String: Any] = ["meta": meta, "timestamp": bars.map { Int($0.date.timeIntervalSince1970) },
                                    "indicators": indicators, "events": events]
        return (HTTPURLResponse(url: url, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: ["Content-Type": "application/json"])!,
                try JSONSerialization.data(withJSONObject: ["chart": ["error": NSNull(), "result": [chart]]]))
    }

    private static func response(_ url: URL, _ body: String) -> (HTTPURLResponse, Data) {
        (HTTPURLResponse(url: url, statusCode: 200, httpVersion: "HTTP/1.1", headerFields: ["Content-Type": "application/json"])!, Data(body.utf8))
    }
}

private final class PricePortURLProtocol: URLProtocol {
    private static let state = TestURLProtocolHandlerState()
    static var handler: TestURLProtocolHandlerState.Handler? {
        get { state.snapshot() }
        set { state.set(newValue) }
    }
    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
    override func startLoading() {
        do {
            let handler = try XCTUnwrap(Self.handler)
            let (response, data) = try handler(request)
            client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
            client?.urlProtocol(self, didLoad: data)
            client?.urlProtocolDidFinishLoading(self)
        } catch { client?.urlProtocol(self, didFailWithError: error) }
    }
    override func stopLoading() {}
}
