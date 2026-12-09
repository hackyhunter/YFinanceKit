import XCTest
@testable import YFinanceKit

final class YFinanceWebSocketReconnectTests: XCTestCase {
    func testBoundedExponentialReconnectBackoff() {
        XCTAssertEqual(YFAsyncWebSocket.reconnectDelayNanoseconds(failure: 1), 1_000_000_000)
        XCTAssertEqual(YFAsyncWebSocket.reconnectDelayNanoseconds(failure: 2), 2_000_000_000)
        XCTAssertEqual(YFAsyncWebSocket.reconnectDelayNanoseconds(failure: 3), 4_000_000_000)
        XCTAssertEqual(YFAsyncWebSocket.reconnectDelayNanoseconds(failure: 4), 8_000_000_000)
        XCTAssertEqual(YFAsyncWebSocket.reconnectDelayNanoseconds(failure: 20), 8_000_000_000)
    }
}
