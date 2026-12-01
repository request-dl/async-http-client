//===----------------------------------------------------------------------===//
//
// This source file is part of the AsyncHTTPClient open source project
//
// Copyright (c) 2021 Apple Inc. and the AsyncHTTPClient project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of AsyncHTTPClient project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import Logging
import NIOConcurrencyHelpers
import NIOCore
import NIOHTTP1
import NIOHTTPCompression
import NIOPosix
import NIOSOCKS
import NIOSSL
import NIOTLS

#if canImport(Network)
import Network
import NIOTransportServices
#endif

extension HTTPConnectionPool {
    struct ConnectionFactory {
        let key: ConnectionPool.Key
        let clientConfiguration: HTTPClient.Configuration
        let tlsConfiguration: TLSConfiguration
        let sslContextCache: SSLContextCache

        init(
            key: ConnectionPool.Key,
            tlsConfiguration: TLSConfiguration?,
            clientConfiguration: HTTPClient.Configuration,
            sslContextCache: SSLContextCache
        ) {
            self.key = key
            self.clientConfiguration = clientConfiguration
            self.sslContextCache = sslContextCache
            self.tlsConfiguration =
                tlsConfiguration ?? clientConfiguration.tlsConfiguration ?? .makeClientConfiguration()
        }

        /// Builds a ``NIOSSLClientHandler`` for `context`/`serverHostname`, routing through
        /// `clientConfiguration.tlsCustomVerification` when the caller has installed one — see that
        /// property's documentation for what setting it implies for NIOSSL's own verification logic.
        func makeNIOSSLClientHandler(context: NIOSSLContext, serverHostname: String?) throws -> NIOSSLClientHandler {
            if let customVerification = self.clientConfiguration.tlsCustomVerification {
                return try NIOSSLClientHandler(
                    context: context,
                    serverHostname: serverHostname,
                    customVerificationCallback: customVerification
                )
            }
            return try NIOSSLClientHandler(context: context, serverHostname: serverHostname)
        }
    }
}

protocol HTTPConnectionRequester: Sendable {
    func http1ConnectionCreated(_: HTTP1Connection.SendableView)
    func http2ConnectionCreated(_: HTTP2Connection.SendableView, maximumStreams: Int)
    func failedToCreateHTTPConnection(_: HTTPConnectionPool.Connection.ID, error: Error)
    func waitingForConnectivity(_: HTTPConnectionPool.Connection.ID, error: Error)
}

extension HTTPConnectionPool.ConnectionFactory {
    func makeConnection<Requester: HTTPConnectionRequester>(
        for requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        http1ConnectionDelegate: HTTP1ConnectionDelegate,
        http2ConnectionDelegate: HTTP2ConnectionDelegate,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        logger: Logger
    ) {
        var logger = logger
        logger[metadataKey: "ahc-connection-id"] = "\(connectionID)"

        let setup = HTTPConnectionSetupRecorder()

        let promise = eventLoop.makePromise(of: NegotiatedProtocol.self)
        promise.futureResult.whenComplete { [logger] result in
            switch result {
            case .success(.http1_1(let channel)):
                do {
                    let connection = try HTTP1Connection.start(
                        channel: channel,
                        connectionID: connectionID,
                        delegate: http1ConnectionDelegate,
                        decompression: self.clientConfiguration.decompression,
                        logger: logger,
                        setup: setup
                    )

                    if let connectionDebugInitializer = self.clientConfiguration.http1_1ConnectionDebugInitializer {
                        connectionDebugInitializer(channel).hop(
                            to: eventLoop
                        ).assumeIsolated().whenComplete { debugInitializerResult in
                            switch debugInitializerResult {
                            case .success:
                                requester.http1ConnectionCreated(connection.sendableView)
                            case .failure(let error):
                                requester.failedToCreateHTTPConnection(connectionID, error: error)
                            }
                        }
                    } else {
                        requester.http1ConnectionCreated(connection.sendableView)
                    }
                } catch {
                    requester.failedToCreateHTTPConnection(connectionID, error: error)
                }
            case .success(.http2(let channel)):
                HTTP2Connection.start(
                    channel: channel,
                    connectionID: connectionID,
                    delegate: http2ConnectionDelegate,
                    decompression: self.clientConfiguration.decompression,
                    maximumConnectionUses: self.clientConfiguration.maximumUsesPerConnection,
                    logger: logger,
                    streamChannelDebugInitializer:
                        self.clientConfiguration.http2StreamChannelDebugInitializer,
                    setup: setup,
                    settingsDeadline: deadline
                ).whenComplete { result in
                    switch result {
                    case .success((let connection, let maximumStreams)):
                        if let connectionDebugInitializer = self.clientConfiguration.http2ConnectionDebugInitializer {
                            connectionDebugInitializer(channel).hop(to: eventLoop).assumeIsolated().whenComplete {
                                debugInitializerResult in
                                switch debugInitializerResult {
                                case .success:
                                    requester.http2ConnectionCreated(
                                        connection.sendableView,
                                        maximumStreams: maximumStreams
                                    )
                                case .failure(let error):
                                    requester.failedToCreateHTTPConnection(
                                        connectionID,
                                        error: error
                                    )
                                }
                            }
                        } else {
                            requester.http2ConnectionCreated(
                                connection.sendableView,
                                maximumStreams: maximumStreams
                            )
                        }
                    case .failure(let error):
                        requester.failedToCreateHTTPConnection(connectionID, error: error)
                    }
                }

            case .failure(var error):
                // let's map `ChannelError.connectTimeout` into a `HTTPClientError.connectTimeout`
                switch error {
                case ChannelError.connectTimeout:
                    error = HTTPClientError.connectTimeout
                default:
                    ()
                }
                requester.failedToCreateHTTPConnection(connectionID, error: error)
            }
        }

        self.makeChannel(
            requester: requester,
            connectionID: connectionID,
            deadline: deadline,
            eventLoop: eventLoop,
            logger: logger,
            setup: setup,
            promise: promise
        )
    }

    enum NegotiatedProtocol {
        case http1_1(Channel)
        case http2(Channel)
    }

    func makeChannel<Requester: HTTPConnectionRequester>(
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        logger: Logger,
        setup: HTTPConnectionSetupRecorder = HTTPConnectionSetupRecorder(),
        promise: EventLoopPromise<NegotiatedProtocol>
    ) {
        if self.key.scheme.isProxyable, let proxy = self.clientConfiguration.proxy {
            switch proxy.type {
            case .socks(let credentials):
                self.makeSOCKSProxyChannel(
                    proxy,
                    credentials: credentials,
                    requester: requester,
                    connectionID: connectionID,
                    deadline: deadline,
                    eventLoop: eventLoop,
                    logger: logger,
                    setup: setup,
                    promise: promise
                )
            case .http:
                self.makeHTTPProxyChannel(
                    proxy,
                    requester: requester,
                    connectionID: connectionID,
                    deadline: deadline,
                    eventLoop: eventLoop,
                    logger: logger,
                    setup: setup,
                    promise: promise
                )
            }
        } else {
            self.makeNonProxiedChannel(
                requester: requester,
                connectionID: connectionID,
                deadline: deadline,
                eventLoop: eventLoop,
                logger: logger,
                setup: setup,
                promise: promise
            )
        }
    }

    private func makeNonProxiedChannel<Requester: HTTPConnectionRequester>(
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        logger: Logger,
        setup: HTTPConnectionSetupRecorder,
        promise: EventLoopPromise<NegotiatedProtocol>
    ) {
        switch self.key.scheme {
        case .http, .httpUnix, .unix:
            self.makePlainChannel(
                requester: requester,
                connectionID: connectionID,
                deadline: deadline,
                eventLoop: eventLoop,
                setup: setup,
                promise: promise
            )
        case .https, .httpsUnix:
            self.makeTLSChannel(
                requester: requester,
                connectionID: connectionID,
                deadline: deadline,
                eventLoop: eventLoop,
                logger: logger,
                setup: setup,
                promise: promise
            )
        }
    }

    private func makePlainChannel<Requester: HTTPConnectionRequester>(
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        setup: HTTPConnectionSetupRecorder,
        promise: EventLoopPromise<NegotiatedProtocol>
    ) {
        precondition(!self.key.scheme.usesTLS, "Unexpected scheme")
        do {
            let bootstrap = try self.makePlainBootstrap(
                requester: requester,
                connectionID: connectionID,
                deadline: deadline,
                eventLoop: eventLoop,
                setup: setup
            )
            setup.markConnectStart()
            bootstrap.connect(target: self.key.connectionTarget).map { channel -> NegotiatedProtocol in
                setup.markConnectEnd()
                Self.recordEstablishmentReport(of: channel, setup: setup)
                return .http1_1(channel)
            }.cascade(to: promise)
        } catch {
            promise.fail(error)
        }
    }

    private func makeHTTPProxyChannel<Requester: HTTPConnectionRequester>(
        _ proxy: HTTPClient.Configuration.Proxy,
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        logger: Logger,
        setup: HTTPConnectionSetupRecorder,
        promise: EventLoopPromise<NegotiatedProtocol>
    ) {
        // A proxy connection starts with a plain text connection to the proxy server. After
        // the connection has been established with the proxy server, the connection might be
        // upgraded to TLS before we send our first request.
        setup.markProxyConnection()
        let bootstrap: NIOClientTCPBootstrapProtocol
        do {
            bootstrap = try self.makePlainBootstrap(
                requester: requester,
                connectionID: connectionID,
                deadline: deadline,
                eventLoop: eventLoop,
                setup: setup
            )
        } catch {
            promise.fail(error)
            return
        }
        setup.markConnectStart()
        bootstrap.connect(host: proxy.host, port: proxy.port).whenComplete { result in
            switch result {
            case .success(let channel):
                Self.recordEstablishmentReport(of: channel, setup: setup)
                let encoder = HTTPRequestEncoder()
                let decoder = ByteToMessageHandler(HTTPResponseDecoder(leftOverBytesStrategy: .dropBytes))
                let proxyHandler = HTTP1ProxyConnectHandler(
                    target: self.key.connectionTarget,
                    proxyAuthorization: proxy.authorization,
                    connectHeaders: proxy.connectHeaders,
                    deadline: deadline
                )

                do {
                    try channel.pipeline.syncOperations.addHandler(encoder)
                    try channel.pipeline.syncOperations.addHandler(decoder)
                    try channel.pipeline.syncOperations.addHandler(proxyHandler)
                } catch {
                    return promise.fail(error)
                }

                // The proxyEstablishedFuture is set as soon as the HTTP1ProxyConnectHandler is in a
                // pipeline. It is created in HTTP1ProxyConnectHandler's handlerAdded method.
                return proxyHandler.proxyEstablishedFuture!.assumeIsolated().flatMap {
                    channel.pipeline.syncOperations.removeHandler(proxyHandler).assumeIsolated().flatMap {
                        channel.pipeline.syncOperations.removeHandler(decoder).assumeIsolated().flatMap {
                            channel.pipeline.syncOperations.removeHandler(encoder)
                        }.nonisolated()
                    }.nonisolated()
                }.flatMap {
                    setup.markTunnelEstablished()
                    return self.setupTLSInProxyConnectionIfNeeded(
                        channel,
                        deadline: deadline,
                        logger: logger,
                        setup: setup
                    )
                }.nonisolated().cascade(to: promise)
            case .failure(let error):
                promise.fail(error)
            }
        }
    }

    private func makeSOCKSProxyChannel<Requester: HTTPConnectionRequester>(
        _ proxy: HTTPClient.Configuration.Proxy,
        credentials: UsernamePasswordCredentials?,
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        logger: Logger,
        setup: HTTPConnectionSetupRecorder,
        promise: EventLoopPromise<NegotiatedProtocol>
    ) {
        // A proxy connection starts with a plain text connection to the proxy server. After
        // the connection has been established with the proxy server, the connection might be
        // upgraded to TLS before we send our first request.
        setup.markProxyConnection()
        let bootstrap: NIOClientTCPBootstrapProtocol
        do {
            bootstrap = try self.makePlainBootstrap(
                requester: requester,
                connectionID: connectionID,
                deadline: deadline,
                eventLoop: eventLoop,
                setup: setup
            )
        } catch {
            promise.fail(error)
            return
        }
        setup.markConnectStart()
        bootstrap.connect(host: proxy.host, port: proxy.port).whenComplete { result in
            switch result {
            case .success(let channel):
                Self.recordEstablishmentReport(of: channel, setup: setup)
                let socksConnectHandler = SOCKSClientHandler(
                    targetAddress: SOCKSAddress(self.key.connectionTarget),
                    credentials: credentials
                )
                let socksEventHandler = SOCKSEventsHandler(deadline: deadline)

                do {
                    try channel.pipeline.syncOperations.addHandler(socksConnectHandler)
                    try channel.pipeline.syncOperations.addHandler(socksEventHandler)
                } catch {
                    return promise.fail(error)
                }

                // The socksEstablishedFuture is set as soon as the SOCKSEventsHandler is in a
                // pipeline. It is created in SOCKSEventsHandler's handlerAdded method.
                socksEventHandler.socksEstablishedFuture!.assumeIsolated().flatMap {
                    channel.pipeline.syncOperations.removeHandler(socksEventHandler).assumeIsolated().flatMap {
                        channel.pipeline.syncOperations.removeHandler(socksConnectHandler)
                    }.nonisolated()
                }.flatMap {
                    setup.markTunnelEstablished()
                    return self.setupTLSInProxyConnectionIfNeeded(
                        channel,
                        deadline: deadline,
                        logger: logger,
                        setup: setup
                    )
                }.nonisolated().cascade(to: promise)
            case .failure(let error):
                promise.fail(error)
            }

        }
    }

    private func setupTLSInProxyConnectionIfNeeded(
        _ channel: Channel,
        deadline: NIODeadline,
        logger: Logger,
        setup: HTTPConnectionSetupRecorder
    ) -> EventLoopFuture<NegotiatedProtocol> {
        switch self.key.scheme {
        case .unix, .httpUnix, .httpsUnix:
            preconditionFailure("Unexpected scheme. Not supported for proxy!")
        case .http:
            return channel.eventLoop.makeSucceededFuture(.http1_1(channel))
        case .https:
            var tlsConfig = self.tlsConfiguration
            switch self.clientConfiguration.httpVersion.configuration {
            case .automatic:
                // since we can support h2, we need to advertise this in alpn
                // "ProtocolNameList" contains the list of protocols advertised by the
                // client, in descending order of preference.
                // https://datatracker.ietf.org/doc/html/rfc7301#section-3.1
                tlsConfig.applicationProtocols = ["h2", "http/1.1"]
            case .http1Only:
                tlsConfig.applicationProtocols = ["http/1.1"]
            }
            self.clientConfiguration.applyLocalIdentityNIOSSL(to: &tlsConfig, for: self.key.origin)

            let sslServerHostname = self.key.serverNameIndicator
            let sslContextFuture = self.sslContextCache.sslContext(
                tlsConfiguration: tlsConfig,
                eventLoop: channel.eventLoop,
                logger: logger
            )

            return sslContextFuture.flatMap { sslContext -> EventLoopFuture<String?> in
                do {
                    let sslHandler = try self.makeNIOSSLClientHandler(
                        context: sslContext,
                        serverHostname: sslServerHostname
                    )
                    setup.markSecureConnectionStart()
                    try channel.pipeline.syncOperations.addHandler(sslHandler)
                    let tlsEventHandler = TLSEventsHandler(deadline: deadline)
                    try channel.pipeline.syncOperations.addHandler(tlsEventHandler)

                    // The tlsEstablishedFuture is set as soon as the TLSEventsHandler is in a
                    // pipeline. It is created in TLSEventsHandler's handlerAdded method.
                    return tlsEventHandler.tlsEstablishedFuture!
                } catch {
                    return channel.eventLoop.makeFailedFuture(error)
                }
            }.flatMap { negotiated -> EventLoopFuture<NegotiatedProtocol> in
                setup.markSecureConnectionEnd()
                Self.recordTLSInfo(of: channel, setup: setup)
                do {
                    let sync = channel.pipeline.syncOperations
                    let context = try sync.context(handlerType: TLSEventsHandler.self)
                    return sync.removeHandler(context: context).flatMapThrowing {
                        try self.matchALPNToHTTPVersion(negotiated, channel: channel)
                    }
                } catch {
                    return channel.eventLoop.makeFailedFuture(error)
                }
            }
        }
    }

    private func makePlainBootstrap<Requester: HTTPConnectionRequester>(
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        setup: HTTPConnectionSetupRecorder
    ) throws -> NIOClientTCPBootstrapProtocol {
        if let localAddress = self.key.localAddress, !localAddress.isIPAddress {
            throw HTTPClientError.invalidLocalAddress
        }

        #if canImport(Network)
        if #available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *),
            let tsBootstrap = NIOTSConnectionBootstrap(validatingGroup: eventLoop)
        {
            var bootstrap =
                tsBootstrap
                .channelOption(
                    NIOTSChannelOptions.waitForActivity,
                    value: self.clientConfiguration.networkFrameworkWaitForConnectivity
                )
                .channelOption(
                    NIOTSChannelOptions.multipathServiceType,
                    value: self.clientConfiguration.enableMultipath ? .handover : .disabled
                )
                .connectTimeout(deadline - NIODeadline.now())
                .channelInitializer { channel in
                    do {
                        try channel.pipeline.syncOperations.addHandler(HTTPClient.NWErrorHandler())
                        try channel.pipeline.syncOperations.addHandler(
                            NWWaitingHandler(requester: requester, connectionID: connectionID)
                        )
                        return channel.eventLoop.makeSucceededVoidFuture()
                    } catch {
                        return channel.eventLoop.makeFailedFuture(error)
                    }
                }
            if let localAddress = self.key.localAddress {
                bootstrap = bootstrap.configureNWParameters { params in
                    params.requiredLocalEndpoint = NWEndpoint.hostPort(
                        host: NWEndpoint.Host(localAddress),
                        port: .any
                    )
                }
            }
            return bootstrap
        }
        #endif

        if let nioBootstrap = ClientBootstrap(validatingGroup: eventLoop) {
            var bootstrap =
                nioBootstrap
                .connectTimeout(deadline - NIODeadline.now())
                .enableMPTCP(clientConfiguration.enableMultipath)
            if let resolver = self.makeResolver(eventLoop: eventLoop, setup: setup) {
                bootstrap = bootstrap.resolver(resolver)
            }
            if let localAddress = self.key.localAddress {
                do {
                    let socketAddress = try SocketAddress(ipAddress: localAddress, port: 0)
                    bootstrap = bootstrap.bind(to: socketAddress)
                } catch {
                    throw HTTPClientError.invalidLocalAddress
                }
            }
            return bootstrap
        }

        preconditionFailure("No matching bootstrap found")
    }

    private func makeTLSChannel<Requester: HTTPConnectionRequester>(
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        logger: Logger,
        setup: HTTPConnectionSetupRecorder,
        promise: EventLoopPromise<NegotiatedProtocol>
    ) {
        precondition(self.key.scheme.usesTLS, "Unexpected scheme")
        // Set by `NWWaitingHandler` when Network.framework refuses the handshake for good. It closes the
        // channel then, and the connection attempt fails with this error instead of the close.
        let permanentWaitingFailure = NIOLockedValueBox<Error?>(nil)
        let bootstrapFuture = self.makeTLSBootstrap(
            requester: requester,
            connectionID: connectionID,
            deadline: deadline,
            eventLoop: eventLoop,
            logger: logger,
            setup: setup,
            permanentWaitingFailure: permanentWaitingFailure
        )

        bootstrapFuture.whenComplete { result in
            switch result {
            case .success(let bootstrap):
                setup.markConnectStart()
                bootstrap.connect(target: self.key.connectionTarget).flatMap {
                    channel -> EventLoopFuture<(Channel, String?)> in
                    // With the NIOSSL handler the TLS handshake starts as soon as the connection is up. With the
                    // Network framework the handshake is already done, `recordEstablishmentReport` corrects that.
                    setup.markConnectEnd()
                    setup.markSecureConnectionStart()
                    Self.recordEstablishmentReport(of: channel, setup: setup)
                    do {
                        // if the channel is closed before flatMap is executed, all ChannelHandler are removed
                        // and TLSEventsHandler is therefore not present either
                        let tlsEventHandler = try channel.pipeline.syncOperations.handler(type: TLSEventsHandler.self)

                        // The tlsEstablishedFuture is set as soon as the TLSEventsHandler is in a
                        // pipeline. It is created in TLSEventsHandler's handlerAdded method.
                        return tlsEventHandler.tlsEstablishedFuture!.assumeIsolated().flatMap { negotiated in
                            setup.markSecureConnectionEnd()
                            Self.recordTLSInfo(of: channel, setup: setup)
                            return channel.pipeline.syncOperations.removeHandler(tlsEventHandler).map {
                                (channel, negotiated)
                            }
                        }.nonisolated()
                    } catch {
                        assert(
                            channel.isActive == false,
                            "if the channel is still active then TLSEventsHandler must be present but got error \(error)"
                        )
                        return channel.eventLoop.makeFailedFuture(HTTPClientError.remoteConnectionClosed)
                    }
                }.flatMapThrowing { channel, alpn in
                    try self.matchALPNToHTTPVersion(alpn, channel: channel)
                }.flatMapErrorThrowing { error in
                    if let permanentFailure = permanentWaitingFailure.withLockedValue({ $0 }) {
                        throw permanentFailure
                    }
                    // If NIOTransportSecurity is used, we want to map NWErrors into NWPOsixErrors or NWTLSError.
                    #if canImport(Network)
                    throw HTTPClient.NWErrorHandler.translateError(error)
                    #else
                    throw error
                    #endif
                }.cascade(to: promise)
            case .failure(let error):
                promise.fail(error)
            }
        }
    }

    private func makeTLSBootstrap<Requester: HTTPConnectionRequester>(
        requester: Requester,
        connectionID: HTTPConnectionPool.Connection.ID,
        deadline: NIODeadline,
        eventLoop: EventLoop,
        logger: Logger,
        setup: HTTPConnectionSetupRecorder,
        permanentWaitingFailure: NIOLockedValueBox<Error?>
    ) -> EventLoopFuture<NIOClientTCPBootstrapProtocol> {
        if let localAddress = self.key.localAddress, !localAddress.isIPAddress {
            return eventLoop.makeFailedFuture(HTTPClientError.invalidLocalAddress)
        }

        var tlsConfig = self.tlsConfiguration
        switch self.clientConfiguration.httpVersion.configuration {
        case .automatic:
            // since we can support h2, we need to advertise this in alpn
            // "ProtocolNameList" contains the list of protocols advertised by the
            // client, in descending order of preference.
            // https://datatracker.ietf.org/doc/html/rfc7301#section-3.1
            tlsConfig.applicationProtocols = ["h2", "http/1.1"]
        case .http1Only:
            tlsConfig.applicationProtocols = ["http/1.1"]
        }

        #if canImport(Network)
        if #available(OSX 10.14, iOS 12.0, tvOS 12.0, watchOS 6.0, *), eventLoop is QoSEventLoop {
            // create NIOClientTCPBootstrap with NIOTS TLS provider
            let localAddr = self.key.localAddress
            let localIdentity = self.clientConfiguration.localIdentityWithCertificatesNetworkFramework(
                for: self.key.origin
            )
            let bootstrapFuture = tlsConfig.getNWProtocolTLSOptions(
                on: eventLoop,
                serverNameIndicatorOverride: key.serverNameIndicatorOverride,
                customVerification: self.clientConfiguration.tlsCustomVerificationNetworkFramework,
                localIdentity: localIdentity?.identity,
                localIdentityCertificates: localIdentity?.certificates ?? [],
                logger: logger
            ).map {
                options -> NIOClientTCPBootstrapProtocol in

                var bootstrap = NIOTSConnectionBootstrap(group: eventLoop)  // validated above
                    .channelOption(
                        NIOTSChannelOptions.waitForActivity,
                        value: self.clientConfiguration.networkFrameworkWaitForConnectivity
                    )
                    .channelOption(
                        NIOTSChannelOptions.multipathServiceType,
                        value: self.clientConfiguration.enableMultipath ? .handover : .disabled
                    )
                    .connectTimeout(deadline - NIODeadline.now())
                    .tlsOptions(options)
                    .channelInitializer { channel in
                        do {
                            try channel.pipeline.syncOperations.addHandler(HTTPClient.NWErrorHandler())
                            try channel.pipeline.syncOperations.addHandler(
                                NWWaitingHandler(
                                    requester: requester,
                                    connectionID: connectionID,
                                    permanentFailure: permanentWaitingFailure
                                )
                            )
                            // we don't need to set a TLS deadline for NIOTS connections, since the
                            // TLS handshake is part of the TS connection bootstrap. If the TLS
                            // handshake times out the complete connection creation will be failed.
                            try channel.pipeline.syncOperations.addHandler(TLSEventsHandler(deadline: nil))
                            return channel.eventLoop.makeSucceededVoidFuture()
                        } catch {
                            return channel.eventLoop.makeFailedFuture(error)
                        }
                    }
                if let localAddress = localAddr {
                    bootstrap = bootstrap.configureNWParameters { params in
                        params.requiredLocalEndpoint = NWEndpoint.hostPort(
                            host: NWEndpoint.Host(localAddress),
                            port: .any
                        )
                    }
                }
                return bootstrap as NIOClientTCPBootstrapProtocol
            }
            return bootstrapFuture
        }
        #endif

        self.clientConfiguration.applyLocalIdentityNIOSSL(to: &tlsConfig, for: self.key.origin)
        let sslContextFuture = sslContextCache.sslContext(
            tlsConfiguration: tlsConfig,
            eventLoop: eventLoop,
            logger: logger
        )

        return eventLoop.submit { [key] () throws -> NIOClientTCPBootstrapProtocol in
            var bootstrap = ClientBootstrap(group: eventLoop)
                .connectTimeout(deadline - NIODeadline.now())
                .enableMPTCP(clientConfiguration.enableMultipath)
            if let resolver = self.makeResolver(eventLoop: eventLoop, setup: setup) {
                bootstrap = bootstrap.resolver(resolver)
            }
            if let localAddress = key.localAddress {
                do {
                    let socketAddress = try SocketAddress(ipAddress: localAddress, port: 0)
                    bootstrap = bootstrap.bind(to: socketAddress)
                } catch {
                    throw HTTPClientError.invalidLocalAddress
                }
            }
            return
                bootstrap
                .channelInitializer { channel in
                    sslContextFuture.flatMap { sslContext -> EventLoopFuture<Void> in
                        do {
                            let sync = channel.pipeline.syncOperations
                            let sslHandler = try self.makeNIOSSLClientHandler(
                                context: sslContext,
                                serverHostname: self.key.serverNameIndicator
                            )
                            let tlsEventHandler = TLSEventsHandler(deadline: deadline)

                            try sync.addHandler(sslHandler)
                            try sync.addHandler(tlsEventHandler)
                            return channel.eventLoop.makeSucceededVoidFuture()
                        } catch {
                            return channel.eventLoop.makeFailedFuture(error)
                        }
                    }
                }
        }
    }

    /// The resolver to connect with, or `nil` to leave it to SwiftNIO's default resolver.
    ///
    /// Everything that resolves host names reports the lookup to `setup`. SwiftNIO's default resolver is not
    /// available to wrap, so `.system` only is measured when the configuration asks for it, which replaces
    /// it with ``SystemDNSResolver``.
    private func makeResolver(
        eventLoop: EventLoop,
        setup: HTTPConnectionSetupRecorder
    ) -> (any (Resolver & Sendable))? {
        switch self.clientConfiguration.dnsResolver.backing {
        case .system:
            #if canImport(Darwin) || canImport(Glibc) || canImport(Musl) || canImport(Android)
            if self.clientConfiguration.collectDNSMetrics {
                return MeasuredDNSResolver(SystemDNSResolver(loop: eventLoop), setup: setup)
            }
            #endif
            return nil
        case .randomized:
            return MeasuredDNSResolver(NIORandomizedDNSResolver(loop: eventLoop), setup: setup)
        }
    }

    /// Asks the Network framework how it established the connection, so the DNS, connect and TLS phases can be
    /// told apart, and records the answer once it arrives. Does nothing for channels that are not Network framework
    /// connections.
    ///
    /// This must not hold the connection back. Putting an asynchronous step between a connection being established
    /// and it being handed over stalls HTTP/2 connections for good, see `HTTP2ClientTests`. Until the report arrives the
    /// connection is reported with the phases as they were observed from the outside. The report is normally there
    /// long before the request has finished.
    static func recordEstablishmentReport(of channel: Channel, setup: HTTPConnectionSetupRecorder) {
        #if canImport(Network)
        if #available(OSX 10.15, iOS 13.0, tvOS 13.0, watchOS 6.0, *), channel.eventLoop is QoSEventLoop {
            let snapshot = setup.snapshot()
            let connectStart = snapshot.connectStart ?? snapshot.start

            channel.getOption(NIOTSChannelOptions.establishmentReport).flatMap { $0 }.whenSuccess { report in
                if let report {
                    setup.record(report, connectStart: connectStart)
                }
            }
        }
        #endif
    }

    /// Records which TLS version the connection negotiated and, where the platform says, which cipher suite. Call this
    /// on the connection's event loop once the TLS handshake is done.
    ///
    /// NIOSSL tells the version, and does not tell the cipher suite. The Network framework tells both, it hands them
    /// out asynchronously, which is why this does not hold anything back.
    ///
    /// A connection made with the Network framework can have its TLS done by NIOSSL, when it goes through a proxy.
    /// The Network framework knows nothing about that TLS, and must not be asked about it.
    static func recordTLSInfo(of channel: Channel, setup: HTTPConnectionSetupRecorder) {
        if let handler = try? channel.pipeline.syncOperations.handler(type: NIOSSLClientHandler.self) {
            setup.setTLSVersion(handler.tlsVersion)
            return
        }

        #if canImport(Network)
        if #available(OSX 10.15, iOS 13.0, tvOS 13.0, watchOS 6.0, *), channel.eventLoop is QoSEventLoop {
            channel.getOption(NIOTSChannelOptions.metadata(NWProtocolTLS.definition)).whenSuccess { metadata in
                guard let tls = metadata as? NWProtocolTLS.Metadata else {
                    return
                }
                let security = tls.securityProtocolMetadata
                setup.setTLSVersion(TLSVersion(sec_protocol_metadata_get_negotiated_tls_protocol_version(security)))
                setup.setTLSCipherSuite(sec_protocol_metadata_get_negotiated_tls_ciphersuite(security).rawValue)
            }
        }
        #endif
    }

    /// Maps the ALPN answer to an HTTP version. An answer the client did not offer is refused and the channel
    /// is closed: NIOSSL refuses one during the handshake, Network.framework completes the handshake.
    func matchALPNToHTTPVersion(_ negotiated: String?, channel: Channel) throws -> NegotiatedProtocol {
        let offersHTTP2: Bool
        switch self.clientConfiguration.httpVersion.configuration {
        case .automatic:
            offersHTTP2 = true
        case .http1Only:
            offersHTTP2 = false
        }

        switch negotiated {
        case .none, .some("http/1.1"):
            return .http1_1(channel)
        case .some("h2") where offersHTTP2:
            return .http2(channel)
        case .some(let unsupported):
            channel.close(promise: nil)
            throw HTTPClientError.serverOfferedUnsupportedApplicationProtocol(unsupported)
        }
    }
}

extension Scheme {
    var isProxyable: Bool {
        switch self {
        case .http, .https:
            return true
        case .unix, .httpUnix, .httpsUnix:
            return false
        }
    }
}

extension ConnectionPool.Key {
    var serverNameIndicator: String? {
        serverNameIndicatorOverride ?? connectionTarget.sslServerHostname
    }
}

extension ConnectionTarget {
    fileprivate var sslServerHostname: String? {
        switch self {
        case .domain(let domain, _): return domain.withoutTrailingDot
        case .ipAddress, .unixSocket: return nil
        }
    }
}

extension SOCKSAddress {
    fileprivate init(_ host: ConnectionTarget) {
        switch host {
        case .ipAddress(_, let address): self = .address(address)
        case .domain(let domain, let port): self = .domain(domain, port: port)
        case .unixSocket: fatalError("Unix Domain Sockets are not supported by SOCKSAddress")
        }
    }
}

extension NIOClientTCPBootstrapProtocol {
    func connect(target: ConnectionTarget) -> EventLoopFuture<Channel> {
        switch target {
        case .ipAddress(_, let socketAddress):
            return self.connect(to: socketAddress)
        case .domain(let domain, let port):
            return self.connect(host: domain, port: port)
        case .unixSocket(let path):
            return self.connect(unixDomainSocketPath: path)
        }
    }
}
