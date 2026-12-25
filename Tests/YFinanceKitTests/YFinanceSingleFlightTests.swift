import Foundation
import XCTest
@testable import YFinanceKit

final class YFinanceSingleFlightTests: XCTestCase {
    func testCancellingOneSubscriberDoesNotCancelSharedOperation() async throws {
        let flights = YFSingleFlight<Int>()
        let gate = SingleFlightLatch()
        let starts = SingleFlightCounter()
        let first = Task {
            try await flights.run(key: "quote") {
                await starts.increment()
                await gate.wait()
                try Task.checkCancellation()
                return 42
            }
        }
        try await waitForSubscribers(flights, count: 1)
        let second = Task {
            try await flights.run(key: "quote") {
                await starts.increment()
                return 99
            }
        }
        try await waitForSubscribers(flights, count: 2)
        first.cancel()
        do {
            _ = try await first.value
            XCTFail("Cancelled subscriber should finish independently")
        } catch is CancellationError {
            // The second subscriber is still awaiting the same operation.
        }
        await gate.open()
        let result = try await second.value
        let count = await starts.value()
        XCTAssertEqual(result, 42)
        XCTAssertEqual(count, 1)
    }

    func testCancellingLastSubscriberStopsFlightAndAllowsReplacement() async throws {
        let flights = YFSingleFlight<Int>()
        let starts = SingleFlightCounter()
        let cancelled = SingleFlightCounter()
        let first = Task {
            try await flights.run(key: "quote") {
                await starts.increment()
                do {
                    try await Task.sleep(nanoseconds: 60_000_000_000)
                    return 1
                } catch {
                    await cancelled.increment()
                    throw error
                }
            }
        }
        try await waitForSubscribers(flights, count: 1)
        // Wait for the operation itself to start, not only its registration.
        for _ in 0..<1_000 {
            if await starts.value() == 1 { break }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        first.cancel()
        do {
            _ = try await first.value
            XCTFail("Expected cancellation")
        } catch is CancellationError {}
        let replacement = try await flights.run(key: "quote") { 7 }
        XCTAssertEqual(replacement, 7)
        for _ in 0..<1_000 {
            if await cancelled.value() == 1 { break }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        let cancellationCount = await cancelled.value()
        XCTAssertEqual(cancellationCount, 1)
    }

    func testTimeoutFlightIdentitySeparatesShortAndLongRequests() {
        XCTAssertNotEqual(YFResilientClient.timeoutFlightKey(1), YFResilientClient.timeoutFlightKey(15))
        XCTAssertEqual(YFResilientClient.timeoutFlightKey(nil), YFResilientClient.timeoutFlightKey(0))
        XCTAssertEqual(YFResilientClient.timeoutFlightKey(nil), YFResilientClient.timeoutFlightKey(.infinity))
    }

    private func waitForSubscribers(_ flights: YFSingleFlight<Int>, count: Int) async throws {
        for _ in 0..<1_000 {
            if await flights.subscriberCount(for: "quote") == count { return }
            try await Task.sleep(nanoseconds: 1_000_000)
        }
        XCTFail("Expected \(count) subscribers")
        throw YFinanceError.missingData("Test subscribers did not register")
    }
}

private actor SingleFlightCounter {
    private var count = 0
    func increment() { count += 1 }
    func value() -> Int { count }
}

private actor SingleFlightLatch {
    private var opened = false
    private var waiters: [CheckedContinuation<Void, Never>] = []
    func wait() async {
        guard !opened else { return }
        await withCheckedContinuation { waiters.append($0) }
    }
    func open() {
        opened = true
        let pending = waiters
        waiters.removeAll()
        for waiter in pending { waiter.resume() }
    }
}
