import XCTest
@testable import YFinanceKit

final class YFinanceEmptyResponseRetryTests: XCTestCase {
    func testEmpty200IsRetryableButRateLimitsAreNot() {
        XCTAssertTrue(YFinanceClient.isEmptySuccessfulYahooResponse(status: 200, data: Data()))
        XCTAssertFalse(YFinanceClient.isEmptySuccessfulYahooResponse(status: 429, data: Data()))
        XCTAssertFalse(YFinanceClient.isEmptySuccessfulYahooResponse(status: 204, data: Data()))
        XCTAssertFalse(YFinanceClient.isEmptySuccessfulYahooResponse(status: 200, data: Data("{}".utf8)))
    }

    func testRetryDelayIsBounded() {
        XCTAssertEqual(YFinanceClient.emptyResponseRetryDelayNanoseconds(attempt: 1), 1_000_000_000)
        XCTAssertEqual(YFinanceClient.emptyResponseRetryDelayNanoseconds(attempt: 2), 2_000_000_000)
        XCTAssertEqual(YFinanceClient.emptyResponseRetryDelayNanoseconds(attempt: 3), 4_000_000_000)
        XCTAssertEqual(YFinanceClient.emptyResponseRetryDelayNanoseconds(attempt: 10), 8_000_000_000)
    }
}
