package de.dlr.soil.interfaces.udp;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.util.Arrays;

public final class LoopbackUdp {
    private LoopbackUdp() {
    }

    public record Frame(InetSocketAddress remote, byte[] data) {
    }

    public static DatagramSocket bind() throws SocketException {
        return bind(0);
    }

    public static DatagramSocket bind(int port) throws SocketException {
        return new DatagramSocket(new InetSocketAddress("127.0.0.1", port));
    }

    public static UdpConnection connect(DatagramSocket socket, InetSocketAddress remote) {
        return new UdpConnection(socket, remote, null);
    }

    public static Frame receive(DatagramSocket socket) {
        byte[] buffer = new byte[65_536];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        try {
            socket.receive(packet);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
        byte[] data = Arrays.copyOfRange(
                packet.getData(), packet.getOffset(), packet.getOffset() + packet.getLength());
        return new Frame((InetSocketAddress) packet.getSocketAddress(), data);
    }

    public static void deliver(UdpConnection connection, byte[] data) {
        connection.deliver(data).join();
    }

    public static void receiveLoop(DatagramSocket socket, UdpConnection connection) {
        try {
            while (!socket.isClosed()) {
                Frame frame = receive(socket);
                deliver(connection, frame.data());
            }
        } catch (UncheckedIOException error) {
            if (!socket.isClosed()) {
                throw error;
            }
        }
    }
}
