import XCTest
@testable import YFinanceKit

final class YFinanceMinorUnitSharesTests: XCTestCase {
    func testMinorUnitQuotesUseMajorCurrencyMarketCap() {
        for currency in ["GBp", "ZAc", "ILA"] {
            let inferred = YFTicker.inferredShares(
                marketCap: 200_000, quotedPrice: 200, currency: currency
            )
            XCTAssertEqual(inferred, 100_000, "Incorrect conversion for \(currency)")
        }
    }

    func testMajorUnitQuotesAreNotRescaled() {
        XCTAssertEqual(
            YFTicker.inferredShares(marketCap: 200_000, quotedPrice: 200, currency: "USD"),
            1_000
        )
        XCTAssertEqual(
            YFTicker.inferredShares(marketCap: 200_000, quotedPrice: 200, currency: "GBP"),
            1_000
        )
        XCTAssertEqual(
            YFTicker.inferredShares(marketCap: 200_000, quotedPrice: 200, currency: nil),
            1_000
        )
    }

    func testInvalidPricesDoNotProduceInvalidShareCounts() {
        XCTAssertNil(YFTicker.inferredShares(marketCap: 1000, quotedPrice: 0, currency: "GBp"))
        XCTAssertNil(YFTicker.inferredShares(marketCap: 1000, quotedPrice: -.infinity, currency: "GBp"))
        XCTAssertNil(YFTicker.inferredShares(marketCap: .nan, quotedPrice: 2, currency: "USD"))
    }
}
