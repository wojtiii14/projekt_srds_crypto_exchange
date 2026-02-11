package com.srds.project;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;

public class DashboardWebSocketServer extends WebSocketServer {
    private static final Logger log = LoggerFactory.getLogger(DashboardWebSocketServer.class);

    public DashboardWebSocketServer(int port) {
        super(new InetSocketAddress(port));
    }
    @Override public void onOpen(WebSocket conn, ClientHandshake handshake) { log.info("Dashboard connected: {}", conn.getRemoteSocketAddress()); }
    @Override public void onClose(WebSocket conn, int code, String reason, boolean remote) { log.info("Dashboard disconnected: {}", conn.getRemoteSocketAddress()); }
    @Override public void onMessage(WebSocket conn, String message) { /* Do nothing */ }
    @Override public void onError(WebSocket conn, Exception ex) {
        if (ex instanceof org.java_websocket.exceptions.InvalidFrameException) {
            // Ignorujemy błędy ramki (częste przy rozłączaniu klienta w Dockerze)
            return;
        }
        log.error("Dashboard WebSocket error", ex);
    }
    @Override public void onStart() { log.info(">>> Dashboard WebSocket Server started on port {}", getPort()); }
}