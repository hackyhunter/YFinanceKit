import Foundation

public struct YFStreamingMessage: Sendable {
    public let raw: YFJSONValue
    public let encodedMessage: String?
    public let payloadData: Data?
    public let pricingData: YFPricingData?

    public var symbol: String? { pricingData?.symbol }
    public var quoteType: YFStreamQuoteType? { pricingData?.quoteTypeValue }
    public var marketHours: YFStreamMarketHours? { pricingData?.marketHoursValue }
}

/// Internal transport seam for offline lifecycle tests. The public initializer
/// continues to use a URLSession WebSocket task.
enum YFWebSocketFrame: Sendable {
    case string(String)
    case data(Data)
    case unknown
}

struct YFWebSocketTransport: Sendable {
    let start: @Sendable () -> Void
    let stop: @Sendable (URLSessionWebSocketTask.CloseCode) -> Void
    let send: @Sendable (String) async throws -> Void
    let receive: @Sendable () async throws -> YFWebSocketFrame
}

public actor YFAsyncWebSocket {
    private let transportFactory: @Sendable () -> YFWebSocketTransport
    private let reconnectSleeper: @Sendable (UInt64) async throws -> Void
    private let verbose: Bool
    private let subscriptionIntervalNanoseconds: UInt64
    private let bufferLimit: Int

    private var task: YFWebSocketTransport?
    private var subscriptions: Set<String> = []
    private var heartbeatTask: Task<Void, Never>?
    private var sendTail: Task<Void, Error>?
    private var manuallyClosed = false

    // Exactly one receive owner per connection. Every consumer gets a bounded
    // newest-preserving quote buffer; a slow consumer cannot retain an unbounded queue.
    private typealias Continuation = AsyncThrowingStream<YFStreamingMessage, Error>.Continuation
    private var consumers: [UUID: Continuation] = [:]
    private var receiveTask: Task<Void, Never>?
    private var receiveGeneration: UUID?

    public init(
        url: URL = URL(string: "wss://streamer.finance.yahoo.com/?version=2")!,
        session: URLSession = .shared,
        verbose: Bool = true,
        subscriptionIntervalSeconds: TimeInterval = 15
    ) {
        self.transportFactory = {
            let socket = session.webSocketTask(with: url)
            return YFWebSocketTransport(
                start: { socket.resume() },
                stop: { socket.cancel(with: $0, reason: nil) },
                send: { try await socket.send(.string($0)) },
                receive: {
                    switch try await socket.receive() {
                    case .string(let text): return .string(text)
                    case .data(let data): return .data(data)
                    @unknown default: return .unknown
                    }
                }
            )
        }
        self.reconnectSleeper = { try await Task.sleep(nanoseconds: $0) }
        self.verbose = verbose
        self.subscriptionIntervalNanoseconds = Self.heartbeatNanoseconds(subscriptionIntervalSeconds)
        self.bufferLimit = 256
    }

    init(
        transportFactory: @escaping @Sendable () -> YFWebSocketTransport,
        reconnectSleeper: @escaping @Sendable (UInt64) async throws -> Void = {
            try await Task.sleep(nanoseconds: $0)
        },
        bufferLimit: Int = 256
    ) {
        self.transportFactory = transportFactory
        self.reconnectSleeper = reconnectSleeper
        self.verbose = false
        self.subscriptionIntervalNanoseconds = 15_000_000_000
        self.bufferLimit = max(1, bufferLimit)
    }

    private static func heartbeatNanoseconds(_ seconds: TimeInterval) -> UInt64 {
        guard seconds.isFinite,
              let nanos = UInt64(exactly: (max(1, seconds) * 1_000_000_000).rounded(.towardZero)) else {
            return 15_000_000_000
        }
        return nanos
    }

    public func connect() {
        manuallyClosed = false
        guard task == nil else { return }
        let transport = transportFactory()
        task = transport
        transport.start()
        if verbose { print("Connected to WebSocket.") }
        startHeartbeatIfNeeded()
    }

    public func close() {
        manuallyClosed = true
        stopReceiving(error: nil, closeCode: .normalClosure)
        if verbose { print("WebSocket connection closed.") }
    }

    public func subscribe(_ symbols: [String]) async throws {
        try Task.checkCancellation()
        connect()
        let cleaned = symbols.map { $0.trimmingCharacters(in: .whitespacesAndNewlines).uppercased() }.filter { !$0.isEmpty }
        subscriptions.formUnion(cleaned)
        try await sendJSON(.object(["subscribe": .array(subscriptions.sorted().map { .string($0) })]))
        if verbose { print("Subscribed to symbols: \(cleaned)") }
    }

    public func subscribe(_ symbol: String) async throws {
        try await subscribe([symbol])
    }

    public func unsubscribe(_ symbols: [String]) async throws {
        try Task.checkCancellation()
        connect()
        let cleaned = symbols.map { $0.trimmingCharacters(in: .whitespacesAndNewlines).uppercased() }.filter { !$0.isEmpty }
        subscriptions.subtract(cleaned)
        try await sendJSON(.object(["unsubscribe": .array(cleaned.map { .string($0) })]))
        if verbose { print("Unsubscribed from symbols: \(cleaned)") }
    }

    public func unsubscribe(_ symbol: String) async throws {
        try await unsubscribe([symbol])
    }

    /// Multiple callers share one receive loop and independent bounded buffers.
    /// When a buffer is full, its oldest unread quote is discarded.
    public func messages() -> AsyncThrowingStream<YFStreamingMessage, Error> {
        let (stream, continuation) = AsyncThrowingStream<YFStreamingMessage, Error>.makeStream(
            bufferingPolicy: .bufferingNewest(bufferLimit)
        )
        if Task.isCancelled {
            continuation.finish()
            return stream
        }

        let token = UUID()
        consumers[token] = continuation
        continuation.onTermination = { [weak self] _ in
            Task {
                guard let self else { return }
                await self.removeConsumer(token)
            }
        }
        if receiveTask == nil {
            let replay = task == nil
            connect()
            let generation = UUID()
            receiveGeneration = generation
            receiveTask = Task { [weak self] in
                guard let self else { return }
                await self.runReceiveLoop(generation: generation, replayOnStart: replay)
            }
        }
        return stream
    }

    public func listen(_ handler: (@Sendable (YFStreamingMessage) -> Void)? = nil) async throws {
        try Task.checkCancellation()
        if verbose { print("Listening for messages...") }
        for try await message in messages() {
            try Task.checkCancellation()
            if let handler {
                handler(message)
            } else {
                print(message.raw)
            }
        }
    }

    private func removeConsumer(_ token: UUID) {
        guard consumers.removeValue(forKey: token) != nil else { return }
        if consumers.isEmpty {
            stopReceiving(error: nil, closeCode: .normalClosure)
        }
    }

    private func stopReceiving(error: Error?, closeCode: URLSessionWebSocketTask.CloseCode) {
        let ending = Array(consumers.values)
        consumers.removeAll()
        receiveGeneration = nil
        receiveTask?.cancel()
        receiveTask = nil
        disconnectTransport(closeCode)
        for continuation in ending {
            continuation.finish(throwing: error)
        }
    }

    private func disconnectTransport(_ closeCode: URLSessionWebSocketTask.CloseCode) {
        heartbeatTask?.cancel()
        heartbeatTask = nil
        sendTail?.cancel()
        sendTail = nil
        let previous = task
        task = nil
        previous?.stop(closeCode)
    }

    private func checkReceiveGeneration(_ generation: UUID) throws {
        try Task.checkCancellation()
        guard receiveGeneration == generation, !manuallyClosed else {
            throw CancellationError()
        }
    }

    private func runReceiveLoop(generation: UUID, replayOnStart: Bool) async {
        var shouldReplay = replayOnStart
        do {
            while true {
                try checkReceiveGeneration(generation)
                let message = try await receiveRecovering(generation: generation, replayOnStart: shouldReplay)
                shouldReplay = false
                try checkReceiveGeneration(generation)
                var terminated: [UUID] = []
                for (token, continuation) in consumers {
                    if case .terminated = continuation.yield(message) {
                        terminated.append(token)
                    }
                }
                for token in terminated { removeConsumer(token) }
            }
        } catch {
            guard receiveGeneration == generation else { return }
            stopReceiving(error: error is CancellationError ? nil : error, closeCode: .goingAway)
        }
    }

    private func sendJSON(_ value: YFJSONValue) async throws {
        try Task.checkCancellation()
        guard let target = task else {
            throw YFinanceError.missingData("WebSocket is not connected")
        }
        let data = try YFJSONValue.encode(value)
        guard let text = String(data: data, encoding: .utf8) else {
            throw YFinanceError.invalidRequest("Failed to encode websocket message")
        }
        // Actor reentrancy can overlap sends while the socket awaits I/O. Queue
        // sends in invocation order, retaining the original transport so an old
        // send can never write into a newly reconnected transport.
        let predecessor = sendTail
        let operation = Task {
            _ = try? await predecessor?.value
            try Task.checkCancellation()
            try await target.send(text)
        }
        sendTail = operation
        try await operation.value
    }

    private func startHeartbeatIfNeeded() {
        guard heartbeatTask == nil, task != nil else { return }
        heartbeatTask = Task { [weak self, subscriptionIntervalNanoseconds] in
            while !Task.isCancelled {
                do {
                    try await Task.sleep(nanoseconds: subscriptionIntervalNanoseconds)
                } catch {
                    return
                }
                guard !Task.isCancelled else { return }
                _ = await self?.sendHeartbeatIfNeeded()
            }
        }
    }

    private func sendHeartbeatIfNeeded() async {
        guard !Task.isCancelled, task != nil, !subscriptions.isEmpty else { return }
        do {
            try await replaySubscriptions()
            if verbose {
                print("Heartbeat subscription sent for symbols: \(subscriptions.sorted())")
            }
        } catch {
            if verbose { print("Heartbeat subscription failed: \(error.localizedDescription)") }
        }
    }

    private func replaySubscriptions() async throws {
        guard !subscriptions.isEmpty else { return }
        try await sendJSON(.object(["subscribe": .array(subscriptions.sorted().map { .string($0) })]))
    }

    // Avoid reconnect storms. A successful message resets the failure budget.
    static func reconnectDelayNanoseconds(failure: Int) -> UInt64 {
        let exponent = min(3, max(0, failure - 1))
        return UInt64(1 << exponent) * 1_000_000_000
    }

    private func receiveRecovering(generation: UUID, replayOnStart: Bool) async throws -> YFStreamingMessage {
        var failures = 0
        var shouldReplay = replayOnStart
        while true {
            try checkReceiveGeneration(generation)
            do {
                if shouldReplay {
                    try await replaySubscriptions()
                    try checkReceiveGeneration(generation)
                    shouldReplay = false
                }
                let message = try await receiveOne()
                try checkReceiveGeneration(generation)
                return message
            } catch {
                try checkReceiveGeneration(generation)
                failures += 1
                if failures > 5 { throw error }

                disconnectTransport(.goingAway)
                try await reconnectSleeper(Self.reconnectDelayNanoseconds(failure: failures))
                try checkReceiveGeneration(generation)
                connect()
                shouldReplay = true
            }
        }
    }

    private func receiveOne() async throws -> YFStreamingMessage {
        guard let task else {
            throw YFinanceError.missingData("WebSocket is not connected")
        }

        let received = try await task.receive()
        switch received {
        case .string(let text):
            let data = Data(text.utf8)
            let raw = (try? YFJSONValue.decode(data: data)) ?? .object([:])
            let encoded = raw["message"]?.stringValue
            let decodedData = encoded.flatMap { Data(base64Encoded: $0) }
            let pricingData: YFPricingData?
            if let decodedData {
                do {
                    pricingData = try YFProtobufDecoder.decodePricingData(decodedData)
                } catch {
                    let hideExceptions = await YFConfigStore.shared.debug.hideExceptions
                    if !hideExceptions {
                        throw error
                    }
                    pricingData = nil
                }
            } else {
                pricingData = nil
            }
            return YFStreamingMessage(raw: raw, encodedMessage: encoded, payloadData: decodedData, pricingData: pricingData)
        case .data(let data):
            let raw = (try? YFJSONValue.decode(data: data)) ?? .object([:])
            let encoded = raw["message"]?.stringValue
            let decodedData = encoded.flatMap { Data(base64Encoded: $0) }
            let pricingData: YFPricingData?
            if let decodedData {
                do {
                    pricingData = try YFProtobufDecoder.decodePricingData(decodedData)
                } catch {
                    let hideExceptions = await YFConfigStore.shared.debug.hideExceptions
                    if !hideExceptions {
                        throw error
                    }
                    pricingData = nil
                }
            } else {
                pricingData = nil
            }
            return YFStreamingMessage(raw: raw, encodedMessage: encoded, payloadData: decodedData, pricingData: pricingData)
        case .unknown:
            throw YFinanceError.invalidRequest("Unknown websocket message type")
        }
    }
}

public final class YFWebSocket: @unchecked Sendable {
    private let asyncSocket: YFAsyncWebSocket
    private let stateLock = NSLock()
    private var listenTask: Task<Void, Never>?
    private var controlTail: Task<Void, Never>?

    public init(
        url: URL = URL(string: "wss://streamer.finance.yahoo.com/?version=2")!,
        verbose: Bool = true
    ) {
        self.asyncSocket = YFAsyncWebSocket(url: url, verbose: verbose)
    }

    deinit {
        listenTask?.cancel()
        let socket = asyncSocket
        let preceding = controlTail
        Task {
            _ = await preceding?.value
            await socket.close()
        }
    }

    // This synchronous facade may be called from arbitrary threads. Serialize
    // control commands (including close) so a prior subscribe cannot reopen a
    // socket after the user's later close. No task captures the facade itself.
    private func enqueue(_ operation: @escaping @Sendable (YFAsyncWebSocket) async -> Void) {
        stateLock.lock()
        defer { stateLock.unlock() }
        enqueueLocked(operation)
    }

    private func enqueueLocked(_ operation: @escaping @Sendable (YFAsyncWebSocket) async -> Void) {
        let socket = asyncSocket
        let preceding = controlTail
        controlTail = Task {
            _ = await preceding?.value
            await operation(socket)
        }
    }

    public func subscribe(_ symbols: [String]) {
        enqueue { _ = try? await $0.subscribe(symbols) }
    }

    public func subscribe(_ symbol: String) {
        subscribe([symbol])
    }

    public func unsubscribe(_ symbols: [String]) {
        enqueue { _ = try? await $0.unsubscribe(symbols) }
    }

    public func unsubscribe(_ symbol: String) {
        unsubscribe([symbol])
    }

    public func listen(_ handler: (@Sendable (YFStreamingMessage) -> Void)? = nil) {
        stateLock.lock()
        defer { stateLock.unlock() }
        listenTask?.cancel()
        let socket = asyncSocket
        let preceding = controlTail
        listenTask = Task {
            _ = await preceding?.value
            guard !Task.isCancelled else { return }
            _ = try? await socket.listen(handler)
        }
    }

    public func close() {
        stateLock.lock()
        defer { stateLock.unlock() }
        listenTask?.cancel()
        listenTask = nil
        enqueueLocked { await $0.close() }
    }
}
