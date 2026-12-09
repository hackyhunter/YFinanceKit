import XCTest
@testable import YFinanceKit

final class YFinanceDataIdV2Tests: XCTestCase {
    private func v2Result(code: String, value: YFJSONValue) -> [YFJSONValue] {
        [.object([code: .array([
            .object(["asOfDate": .string("2025-03-31"), "restatedValue": .object(["raw": value])])
        ])])]
    }

    func testRestatedRevenueFallback() {
        let result = v2Result(code: "EQ2CG_12M", value: .number(19_300_000_000))
        let points = YFinanceClient.dataIdV2Points(in: result, code: "EQ2CG_12M")
        XCTAssertEqual(points.first?.asOfDate, "2025-03-31")
        XCTAssertEqual(points.first?.value, 19_300_000_000)
    }

    func testQuarterlyEPSFallback() {
        let points = YFinanceClient.dataIdV2Points(
            in: v2Result(code: "EQ4P8_3M", value: .number(0.80)),
            code: "EQ4P8_3M"
        )
        XCTAssertEqual(points.first?.value, 0.80)
    }

    func testTrailingShareCountFallback() {
        let points = YFinanceClient.dataIdV2Points(
            in: v2Result(code: "EQAFC_TTM", value: .number(2_000_000)),
            code: "EQAFC_TTM"
        )
        XCTAssertEqual(points.first?.value, 2_000_000)
    }

    func testMalformedV2FieldsAreIgnored() {
        let result: [YFJSONValue] = [.object([
            "EQ4P8_12M": .array([
                .object(["asOfDate": .string("2025-03-31"), "restatedValue": .object(["raw": .string("not a number")])]),
                .object(["asOfDate": .string("2024-03-31"), "restatedValue": .object(["raw": .number(.infinity)])])
            ])
        ])]
        XCTAssertTrue(YFinanceClient.dataIdV2Points(in: result, code: "EQ4P8_12M").isEmpty)
    }
}
