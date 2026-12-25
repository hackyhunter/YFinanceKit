import XCTest
@testable import YFinanceKit

final class YFinanceHistoryRangeClippingTests: XCTestCase {
    private func day(_ value: String) -> Date {
        let formatter = ISO8601DateFormatter()
        return formatter.date(from: value + "T00:00:00Z")!
    }

    private func bar(_ value: String) -> YFHistoryBar {
        YFHistoryBar(
            date: day(value), open: 10, high: 11, low: 9,
            close: 10, adjustedClose: 10, volume: 100
        )
    }

    func testDailyClipsBothBounds() {
        let bars = ["2022-12-29", "2022-12-30", "2023-01-02", "2023-01-03"].map(bar)
        let clipped = YFinanceClient.clippedHistoryBars(
            bars, start: day("2022-12-30"), end: day("2023-01-03"), interval: .oneDay
        )
        XCTAssertEqual(clipped.map(\.date), [day("2022-12-30"), day("2023-01-02")])
    }

    func testWeeklyPreservesOverlappingInitialCandle() {
        let bars = ["2022-12-19", "2022-12-26", "2023-01-02", "2023-01-09"].map(bar)
        let clipped = YFinanceClient.clippedHistoryBars(
            bars, start: day("2022-12-28"), end: day("2023-01-05"), interval: .oneWeek
        )
        XCTAssertEqual(clipped.map(\.date), [day("2022-12-26"), day("2023-01-02")])
    }

    func testHourlyClipsStartInclusiveEndExclusive() {
        let bars = ["2022-12-29", "2022-12-30", "2023-01-02"].map(bar)
        let clipped = YFinanceClient.clippedHistoryBars(
            bars, start: day("2022-12-30"), end: day("2023-01-02"), interval: .oneHour
        )
        XCTAssertEqual(clipped.map(\.date), [day("2022-12-30")])
    }
}
