import Foundation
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

    func testTwoConsumersShareOneReceiveAndBothGetQuotes() async throws {
        let fixture = SocketLifecycleFixture()
        let socket = YFAsyncWebSocket(transportFactory: { fixture.transport() })
        let first = await socket.messages()
        let second = await socket.messages()
        await fixture.push(7)

        try await Self.waitFor { await fixture.receiveCalls >= 2 }
        let firstValues = try await Self.read(1, from: first)
        let secondValues = try await Self.read(1, from: second)
        XCTAssertEqual(firstValues, [7])
        XCTAssertEqual(secondValues, [7])
        let concurrent = await fixture.sawConcurrentReceive
        XCTAssertFalse(concurrent)
        await socket.close()
    }

    func testSlowConsumerDiscardsOldQuotesAndKeepsNewest() async throws {
        let fixture = SocketLifecycleFixture()
        let socket = YFAsyncWebSocket(transportFactory: { fixture.transport() }, bufferLimit: 2)
        let stream = await socket.messages()
        for value in 1...5 { await fixture.push(value) }
        // A sixth receive can occur only after the fifth message has been yielded.
        try await Self.waitFor { await fixture.receiveCalls >= 6 }
        let values = try await Self.read(2, from: stream)
        XCTAssertEqual(values, [4, 5])
        await socket.close()
    }

    func testReconnectReplaysSubscriptionsAndContinuesStream() async throws {
        let first = SocketLifecycleFixture()
        let second = SocketLifecycleFixture()
        let factory = SocketLifecycleFactory([first, second])
        let socket = YFAsyncWebSocket(transportFactory: { factory.make() }, reconnectSleeper: { _ in })
        try await socket.subscribe("ABC")
        let stream = await socket.messages()
        await first.fail()
        await second.push(9)

        let values = try await Self.read(1, from: stream)
        let sent = await second.sentMessages
        XCTAssertEqual(values, [9])
        XCTAssertTrue(sent.contains { $0.contains("ABC") })
        XCTAssertEqual(factory.connectionCount, 2)
        await socket.close()
        try await Self.waitFor { await second.stopCalls == 1 }
    }

    func testLastConsumerCancellationStopsTransportAndCanStartNewStream() async throws {
        let first = SocketLifecycleFixture()
        let second = SocketLifecycleFixture()
        let factory = SocketLifecycleFactory([first, second])
        let socket = YFAsyncWebSocket(transportFactory: { factory.make() })
        let stream = await socket.messages()
        let reader = Task {
            do {
                for try await _ in stream {}
            } catch {
                // Cancellation can terminate an async stream normally.
            }
        }
        try await Self.waitFor { await first.receiveCalls == 1 }
        reader.cancel()
        await reader.value
        try await Self.waitFor { await first.stopCalls == 1 }

        let reopened = await socket.messages()
        await second.push(12)
        let values = try await Self.read(1, from: reopened)
        XCTAssertEqual(values, [12])
        XCTAssertEqual(factory.connectionCount, 2)
        await socket.close()
    }

    private static func waitFor(_ predicate: @escaping @Sendable () async -> Bool) async throws {
        for _ in 0..<500 {
            if await predicate() { return }
            try await Task.sleep(nanoseconds: 2_000_000)
        }
        throw SocketLifecycleTestError.timeout
    }

    private static func read(
        _ count: Int, from stream: AsyncThrowingStream<YFStreamingMessage, Error>
    ) async throws -> [Int] {
        try await withThrowingTaskGroup(of: [Int].self) { group in
            group.addTask {
                var values: [Int] = []
                for try await message in stream {
                    guard let value = message.raw["n"]?.intValue else {
                        throw SocketLifecycleTestError.invalidMessage
                    }
                    values.append(value)
                    if values.count == count { return values }
                }
                return values
            }
            group.addTask {
                try await Task.sleep(nanoseconds: 2_000_000_000)
                throw SocketLifecycleTestError.timeout
            }
            defer { group.cancelAll() }
            return try await group.next() ?? []
        }
    }
}

private enum SocketLifecycleTestError: Error {
    case disconnected, timeout, concurrentReceive, invalidMessage
}

private actor SocketLifecycleFixture {
    typealias Message = YFWebSocketFrame
    private var queue: [Result<Message, Error>] = []
    private var waiting: CheckedContinuation<Message, Error>?
    private(set) var receiveCalls = 0
    private(set) var stopCalls = 0
    private(set) var sawConcurrentReceive = false
    private(set) var sentMessages: [String] = []

    nonisolated func transport() -> YFWebSocketTransport {
        YFWebSocketTransport(
            start: {},
            stop: { _ in _ = Task { await self.stop() } },
            send: { await self.send($0) },
            receive: { try await self.receive() }
        )
    }

    private func send(_ text: String) {
        sentMessages.append(text)
    }

    private func receive() async throws -> Message {
        receiveCalls += 1
        guard waiting == nil else {
            sawConcurrentReceive = true
            throw SocketLifecycleTestError.concurrentReceive
        }
        if !queue.isEmpty { return try queue.removeFirst().get() }
        if stopCalls > 0 { throw CancellationError() }
        return try await withCheckedThrowingContinuation { waiting = $0 }
    }

    func push(_ number: Int) {
        deliver(.success(.string("{\"n\":\(number)}")))
    }

    func fail() {
        deliver(.failure(SocketLifecycleTestError.disconnected))
    }

    private func deliver(_ result: Result<Message, Error>) {
        if let continuation = waiting {
            waiting = nil
            continuation.resume(with: result)
        } else {
            queue.append(result)
        }
    }

    private func stop() {
        stopCalls += 1
        if let continuation = waiting {
            waiting = nil
            continuation.resume(throwing: CancellationError())
        }
    }
}

private final class SocketLifecycleFactory: @unchecked Sendable {
    private let fixtures: [SocketLifecycleFixture]
    private let lock = NSLock()
    private var next = 0

    init(_ fixtures: [SocketLifecycleFixture]) {
        self.fixtures = fixtures
    }

    var connectionCount: Int {
        lock.lock()
        defer { lock.unlock() }
        return next
    }

    func make() -> YFWebSocketTransport {
        lock.lock()
        defer { lock.unlock() }
        let fixture = fixtures[min(next, fixtures.count - 1)]
        next += 1
        return fixture.transport()
    }
}
