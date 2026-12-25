import Foundation

/// Bound dates before converting them to integer Yahoo epochs or passing them
/// through exchange calendar/repair arithmetic. Foundation's conventional
/// distant-past/future dates comfortably contain any Yahoo finance history.
enum YFHistoryDateBoundary {
    private static func isSupported(_ date: Date) -> Bool {
        let seconds = date.timeIntervalSince1970
        return seconds.isFinite
            && seconds >= Date.distantPast.timeIntervalSince1970
            && seconds <= Date.distantFuture.timeIntervalSince1970
    }

    static func requestEpoch(_ date: Date) throws -> Int {
        guard isSupported(date),
              let epoch = Int(exactly: date.timeIntervalSince1970.rounded(.towardZero)) else {
            throw YFinanceError.invalidRequest("Requested date is outside the supported calendar range")
        }
        return epoch
    }

    static func providerDate(_ epoch: Int, field: String) throws -> Date {
        let date = Date(timeIntervalSince1970: TimeInterval(epoch))
        guard isSupported(date) else {
            throw YFinanceError.missingData("Yahoo \(field) timestamp is outside the supported calendar range")
        }
        return date
    }
}
