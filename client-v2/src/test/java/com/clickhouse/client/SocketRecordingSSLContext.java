package com.clickhouse.client;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.security.KeyManagementException;
import java.security.SecureRandom;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLContextSpi;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSessionContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;

/**
 * An {@link SSLContext} for tests that records each {@link SSLSocket} that its socket factory creates. The base
 * context creates the sockets and does all other work. This class does not change the sockets: their protocols,
 * named groups and other parameters stay as the base context and the caller set them. Give it to a client with
 * {@code Client.Builder#setSSLContext}, then read {@link #getSockets()} to check the TLS sessions of the client.
 */
public final class SocketRecordingSSLContext extends SSLContext {

    private final List<SSLSocket> sockets;

    /**
     * @param base context that creates the sockets and does all other work
     */
    public SocketRecordingSSLContext(SSLContext base) {
        this(base, new CopyOnWriteArrayList<>());
    }

    private SocketRecordingSSLContext(SSLContext base, List<SSLSocket> sockets) {
        super(new Spi(base, sockets), base.getProvider(), "TLS");
        this.sockets = sockets;
    }

    /**
     * @return the sockets that the socket factory of this context created, in the order of creation
     */
    public List<SSLSocket> getSockets() {
        return Collections.unmodifiableList(sockets);
    }

    private static final class Spi extends SSLContextSpi {
        private final SSLContext base;
        private final List<SSLSocket> sockets;

        Spi(SSLContext base, List<SSLSocket> sockets) {
            this.base = base;
            this.sockets = sockets;
        }

        private Socket record(Socket socket) {
            sockets.add((SSLSocket) socket);
            return socket;
        }

        @Override
        protected SSLSocketFactory engineGetSocketFactory() {
            SSLSocketFactory factory = base.getSocketFactory();
            return new SSLSocketFactory() {
                @Override
                public String[] getDefaultCipherSuites() {
                    return factory.getDefaultCipherSuites();
                }

                @Override
                public String[] getSupportedCipherSuites() {
                    return factory.getSupportedCipherSuites();
                }

                @Override
                public Socket createSocket() throws IOException {
                    return record(factory.createSocket());
                }

                @Override
                public Socket createSocket(Socket s, String host, int port, boolean autoClose) throws IOException {
                    return record(factory.createSocket(s, host, port, autoClose));
                }

                @Override
                public Socket createSocket(Socket s, InputStream consumed, boolean autoClose) throws IOException {
                    return record(factory.createSocket(s, consumed, autoClose));
                }

                @Override
                public Socket createSocket(String host, int port) throws IOException {
                    return record(factory.createSocket(host, port));
                }

                @Override
                public Socket createSocket(String host, int port, InetAddress localHost, int localPort)
                        throws IOException {
                    return record(factory.createSocket(host, port, localHost, localPort));
                }

                @Override
                public Socket createSocket(InetAddress host, int port) throws IOException {
                    return record(factory.createSocket(host, port));
                }

                @Override
                public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort)
                        throws IOException {
                    return record(factory.createSocket(address, port, localAddress, localPort));
                }
            };
        }

        @Override
        protected void engineInit(KeyManager[] km, TrustManager[] tm, SecureRandom random)
                throws KeyManagementException {
            base.init(km, tm, random);
        }

        @Override
        protected SSLServerSocketFactory engineGetServerSocketFactory() {
            return base.getServerSocketFactory();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine() {
            return base.createSSLEngine();
        }

        @Override
        protected SSLEngine engineCreateSSLEngine(String host, int port) {
            return base.createSSLEngine(host, port);
        }

        @Override
        protected SSLSessionContext engineGetServerSessionContext() {
            return base.getServerSessionContext();
        }

        @Override
        protected SSLSessionContext engineGetClientSessionContext() {
            return base.getClientSessionContext();
        }

        @Override
        protected SSLParameters engineGetDefaultSSLParameters() {
            return base.getDefaultSSLParameters();
        }

        @Override
        protected SSLParameters engineGetSupportedSSLParameters() {
            return base.getSupportedSSLParameters();
        }
    }
}
