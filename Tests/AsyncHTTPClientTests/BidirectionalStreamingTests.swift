//===----------------------------------------------------------------------===//
//
// This source file is part of the AsyncHTTPClient open source project
//
// Copyright (c) 2026 Apple Inc. and the AsyncHTTPClient project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of AsyncHTTPClient project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import AsyncHTTPClient
import NIOCore
import NIOHTTP1
import Testing

@Suite("Request and response streaming")
struct BidirectionalStreamingTests {
    @Test func requestBodyIsNotSentAfterTheResponseIsComplete() async throws {
        let (bodyStream, bodyWriteContinuation) = AsyncStream.makeStream(of: AsyncStream<ByteBuffer>.self)
        let httpBin = HTTPBin(.http1_1(ssl: false)) { _ in
            let (stream, continuation) = AsyncStream.makeStream(of: ByteBuffer.self)
            bodyWriteContinuation.yield(stream)
            return HTTPRequestStreamingChannel(bodyStreamContinuation: continuation)
        }

        defer { #expect(throws: Never.self) { try httpBin.shutdown() } }

        let httpClient = HTTPClient(eventLoopGroupProvider: .singleton)

        defer { #expect(throws: Never.self) { try httpClient.syncShutdown() } }

        var request = HTTPClientRequest(url: "http://localhost:\(httpBin.port)")
        let (stream, continuation) = AsyncStream.makeStream(of: ByteBuffer.self)
        request.body = .stream(stream, length: .unknown)

        await #expect(throws: Never.self) {
            let response = try await httpClient.execute(request, timeout: .seconds(60), logger: nil)
            var iterator = response.body.makeAsyncIterator()
            #expect(try await iterator.next() == nil)  // response is finished.
        }

        var bodyStreamIterator = bodyStream.makeAsyncIterator()

        let serverRequestStream = await bodyStreamIterator.next()
        guard let serverRequestStream else {
            Issue.record("Could not get the server request stream")
            return
        }
        var receivedWritesIterator = serverRequestStream.makeAsyncIterator()

        // The response is complete and the request body is not, so the client abandons the upload and
        // closes the connection. What the body produces from now on doesn't reach the server.
        continuation.yield(ByteBuffer(string: "Hello World!"))
        #expect(await receivedWritesIterator.next() == nil)
        continuation.finish()
    }
}

final class HTTPRequestStreamingChannel: ChannelInboundHandler & SendableMetatype {
    typealias InboundIn = HTTPServerRequestPart
    typealias OutboundOut = HTTPServerResponsePart

    let bodyStreamContinuation: AsyncStream<ByteBuffer>.Continuation

    init(bodyStreamContinuation: AsyncStream<ByteBuffer>.Continuation) {
        self.bodyStreamContinuation = bodyStreamContinuation
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let reqPart = self.unwrapInboundIn(data)
        switch reqPart {
        case .head:
            let responseHead = HTTPResponseHead(version: .http1_1, status: .ok)
            context.write(self.wrapOutboundOut(.head(responseHead)), promise: nil)
            context.write(self.wrapOutboundOut(.end(nil)), promise: nil)
            context.flush()
        case .body(let body):
            self.bodyStreamContinuation.yield(body)
        case .end:
            self.bodyStreamContinuation.finish()
        @unknown default:
            Issue.record("Unhandled case: \(reqPart)")
        }
    }

    func channelInactive(context: ChannelHandlerContext) {
        self.bodyStreamContinuation.finish()
        context.fireChannelInactive()
    }
}
