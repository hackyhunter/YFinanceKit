import XCTest
@testable import YFinanceKit

final class YFinanceFastInfoFallbackTests: XCTestCase {
    func testMissingMarketCapAndPreviousCloseRecoverFromSummary() {
        let original: [String: YFJSONValue] = [
            "marketCap": .null, "previousClose": .null, "lastPrice": .number(101)
        ]
        let summary: YFJSONValue = .object([
            "price": .object(["marketCap": .object(["raw": .number(5_000)])]),
            "summaryDetail": .object(["previousClose": .object(["raw": .number(99)])])
        ])
        let completed = YFTicker.completeFastInfo(original, from: summary)
        XCTAssertEqual(completed["marketCap"]?.doubleValue, 5_000)
        XCTAssertEqual(completed["previousClose"]?.doubleValue, 99)
        XCTAssertEqual(completed["lastPrice"]?.doubleValue, 101)
    }

    func testExistingQuoteValuesTakePrecedence() {
        let original: [String: YFJSONValue] = [
            "marketCap": .number(8_000), "previousClose": .number(98)
        ]
        let summary: YFJSONValue = .object([
            "price": .object([
                "marketCap": .object(["raw": .number(5_000)]),
                "regularMarketPreviousClose": .object(["raw": .number(99)])
            ])
        ])
        let completed = YFTicker.completeFastInfo(original, from: summary)
        XCTAssertEqual(completed["marketCap"]?.doubleValue, 8_000)
        XCTAssertEqual(completed["previousClose"]?.doubleValue, 98)
    }
}
