import XCTest
@testable import YFinanceKit

final class YFinanceCrumbTimeoutPropagationTests: XCTestCase {
    func testCallerTimeoutPolicy() async {
        let store = YFCrumbStore(session: .shared, userAgent: "UnitTests")
        let quarter = await store.effectiveRequestTimeout(0.25)
        let two = await store.effectiveRequestTimeout(2)
        XCTAssertEqual(quarter, 0.25)
        XCTAssertEqual(two, 2)
    }

    func testInvalidTimeoutPreservesDefault() async {
        let store = YFCrumbStore(session: .shared, userAgent: "UnitTests")
        let fallback = await store.effectiveRequestTimeout(nil)
        let zero = await store.effectiveRequestTimeout(0)
        let nan = await store.effectiveRequestTimeout(.nan)
        XCTAssertEqual(fallback, 10)
        XCTAssertEqual(zero, 10)
        XCTAssertEqual(nan, 10)
    }
}
