import XCTest
@testable import YFinanceKit

final class YFinanceThirtyMinuteAlignmentTests: XCTestCase {
    func testNSEQuarterHourOpenOffsetsThirtyMinuteWindows() {
        // All epochs use a single fictitious day, measured from midnight UTC.
        let open = 9 * 3600 + 15 * 60
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: open, sessionStart: open), open)
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: open + 15 * 60, sessionStart: open), open)
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: open + 30 * 60, sessionStart: open), open + 1800)
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: open + 45 * 60, sessionStart: open), open + 1800)
    }

    func testStandardHalfHourOpenKeepsPreviousBucketing() {
        let open = 9 * 3600 + 30 * 60
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: open, sessionStart: open), open)
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: open + 900, sessionStart: open), open)
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: open + 1800, sessionStart: open), open + 1800)
    }

    func testAbsentMetadataFallsBackToHalfHourWallClockBins() {
        let timestamp = 9 * 3600 + 15 * 60
        XCTAssertEqual(YFinanceClient.thirtyMinuteBucketStart(timestamp: timestamp, sessionStart: nil), 9 * 3600)
    }
}
