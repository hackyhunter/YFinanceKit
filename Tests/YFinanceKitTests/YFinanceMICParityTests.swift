import XCTest
@testable import YFinanceKit

final class YFinanceMICParityTests: XCTestCase {
    func testCboeAustraliaCHIAMapping() throws {
        XCTAssertEqual(try yahooTicker(baseSymbol: "IBTC", mic: "CHIA"), "IBTC.XA")
        XCTAssertEqual(try yahooTicker(baseSymbol: "IBTC", mic: "chia"), "IBTC.XA")
        XCTAssertEqual(try yahooTicker(baseSymbol: " IBTC ", mic: " .chia "), "IBTC.XA")
        XCTAssertEqual(try yahoo_ticker("IBTC", mic_code: "CHIA"), "IBTC.XA")
    }

    func testExistingAustralianMICMappingsRemainDistinct() throws {
        XCTAssertEqual(try yahooTicker(baseSymbol: "BHP", mic: "XASX"), "BHP.AX")
        XCTAssertEqual(try yahooTicker(baseSymbol: "IBTC", mic: "XAUS"), "IBTC.XA")
    }
}
