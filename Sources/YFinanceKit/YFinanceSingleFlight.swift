import Foundation

/// Shares one provider task among active subscribers. Cancellation belongs to
/// the subscriber, not the task, until the last subscriber leaves.
actor YFSingleFlight<Value: Sendable> {
    private struct Outcome: Sendable {
        let result: Result<Value, Error>
        let joinedExisting: Bool
    }

    private struct Subscriber {
        let continuation: CheckedContinuation<Outcome, Never>
        let joinedExisting: Bool
    }

    private struct Flight {
        let generation: UUID
        let task: Task<Void, Never>
        var subscribers: [UUID: Subscriber]
    }

    private var flights: [String: Flight] = [:]

    func run(
        key: String,
        onCoalesced: @Sendable () async -> Void = {},
        operation: @escaping @Sendable () async throws -> Value
    ) async throws -> Value {
        try Task.checkCancellation()
        let subscriberID = UUID()
        let outcome = await withTaskCancellationHandler(
            operation: {
                await withCheckedContinuation { (continuation: CheckedContinuation<Outcome, Never>) in
                    // Covers cancellation that arrived before registration.
                    if Task.isCancelled {
                        continuation.resume(returning: Outcome(result: .failure(CancellationError()), joinedExisting: false))
                        return
                    }
                    if var flight = flights[key] {
                        flight.subscribers[subscriberID] = Subscriber(continuation: continuation, joinedExisting: true)
                        flights[key] = flight
                        return
                    }

                    let generation = UUID()
                    let task = Task {
                        let result: Result<Value, Error>
                        do {
                            result = .success(try await operation())
                        } catch {
                            result = .failure(error)
                        }
                        self.complete(key: key, generation: generation, result: result)
                    }
                    flights[key] = Flight(
                        generation: generation,
                        task: task,
                        subscribers: [subscriberID: Subscriber(continuation: continuation, joinedExisting: false)]
                    )
                }
            },
            onCancel: {
                Task { await self.cancel(key: key, subscriberID: subscriberID) }
            }
        )

        if outcome.joinedExisting { await onCoalesced() }
        try Task.checkCancellation()
        return try outcome.result.get()
    }

    private func complete(key: String, generation: UUID, result: Result<Value, Error>) {
        // A cancelled older flight may complete after its replacement started.
        guard let flight = flights[key], flight.generation == generation else { return }
        flights.removeValue(forKey: key)
        for subscriber in flight.subscribers.values {
            subscriber.continuation.resume(returning: Outcome(result: result, joinedExisting: subscriber.joinedExisting))
        }
    }

    private func cancel(key: String, subscriberID: UUID) {
        guard var flight = flights[key],
              let subscriber = flight.subscribers.removeValue(forKey: subscriberID) else { return }
        if flight.subscribers.isEmpty {
            flights.removeValue(forKey: key)
            flight.task.cancel()
        } else {
            flights[key] = flight
        }
        subscriber.continuation.resume(returning: Outcome(result: .failure(CancellationError()), joinedExisting: subscriber.joinedExisting))
    }

    // Internal for deterministic concurrency tests; not a public API.
    func subscriberCount(for key: String) -> Int {
        flights[key]?.subscribers.count ?? 0
    }
}
