import XCTest
@testable import YFinanceKit

final class YFinanceYTDWeeklyAlignmentTests: XCTestCase {
    private var utcCalendar: Calendar {
        var calendar = Calendar(identifier: .gregorian)
        calendar.timeZone = TimeZone(secondsFromGMT: 0)!
        return calendar
    }

    private func date(_ iso: String) -> Date {
        ISO8601DateFormatter().date(from: iso + "T00:00:00Z")!
    }

    func test2026YTDWeekStartsThursday() {
        let cal = utcCalendar
        XCTAssertEqual(YFinanceClient.ytdWeekStart(for: date("2026-01-01"), calendar: cal), date("2026-01-01"))
        XCTAssertEqual(YFinanceClient.ytdWeekStart(for: date("2026-01-07"), calendar: cal), date("2026-01-01"))
        XCTAssertEqual(YFinanceClient.ytdWeekStart(for: date("2026-01-08"), calendar: cal), date("2026-01-08"))
        XCTAssertEqual(YFinanceClient.ytdWeekStart(for: date("2026-01-15"), calendar: cal), date("2026-01-15"))
    }

    func testNewYearHolidayFirstTradingDayStillUsesJanuaryFirstAnchor() {
        let cal = utcCalendar
        XCTAssertEqual(YFinanceClient.ytdWeekStart(for: date("2026-01-02"), calendar: cal), date("2026-01-01"))
        XCTAssertEqual(YFinanceClient.ytdWeekStart(for: date("2026-01-05"), calendar: cal), date("2026-01-01"))
    }
}
