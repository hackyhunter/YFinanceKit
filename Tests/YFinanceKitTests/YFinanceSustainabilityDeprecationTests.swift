import XCTest
@testable import YFinanceKit

final class YFinanceSustainabilityDeprecationTests: XCTestCase {
    func testRetiredESGMethodReturnsEmptyWithoutYahooRequest() async throws {
        // No mocked transport: this would reach Yahoo if sustainability still fetched esgScores.
        let ticker = YFTicker("AAPL")
        let result = try await ticker.sustainability()
        XCTAssertEqual(result.objectValue?.count, 0)
    }

    func testTableAndAliasRemainCallable() async throws {
        let ticker = YFTicker("AAPL")
        let table = try await ticker.sustainabilityTable()
        _ = table
        let alias = try await ticker.get_sustainability()
        XCTAssertEqual(alias.objectValue?.count, 0)
    }
}
