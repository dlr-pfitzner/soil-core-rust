package de.dlr.soil.interfaces.tcp;

import de.dlr.soil.components.Receiver;
import de.dlr.soil.connection.DataMessageSplitter;
import de.dlr.soil.connection.HostedObservableStorage;
import de.dlr.soil.connection.HostedStorage;
import de.dlr.soil.connection.RemoteObservableStorage;
import de.dlr.soil.connection.RemoteStorage;
import de.dlr.soil.data.Path;
import de.dlr.soil.data.Sample;
import de.dlr.soil.data.SampleTree;
import de.dlr.soil.data.Value;
import de.dlr.soil.encoding.binary.BinaryEncoding;
import de.dlr.soil.encoding.protobuf.ProtobufEncoding;
import de.dlr.soil.framing.SyncByteLengthFraming;
import de.dlr.soil.interfaces.udp.LoopbackUdp;
import de.dlr.soil.interfaces.udp.UdpConnection;
import de.dlr.soil.messaging.Message;
import de.dlr.soil.messaging.MessageConnection;
import de.dlr.soil.messaging.MessageReceiver;
import de.dlr.soil.messaging.MessageType;
import de.dlr.soil.storage.InMemoryStorage;
import de.dlr.soil.storage.MultiSubscriberStorage;
import de.dlr.soil.storage.ObservingStorage;
import de.dlr.soil.subscriptions.StorageSubscription;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public final class SoilJavaInterop {
    private static final int LARGE_SAMPLES = 6000;
    private static final int LARGE_CHUNK = 128;

    private SoilJavaInterop() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            throw new IllegalArgumentException("missing command");
        }
        switch (args[0]) {
            case "codec" -> codec();
            case "protobuf-codec" -> protobufCodec();
            case "udp-client" -> udpClient(Integer.parseInt(args[1]));
            case "udp-server" -> udpServer();
            case "client" -> client(Integer.parseInt(args[1]), false);
            case "large-client" -> client(Integer.parseInt(args[1]), true);
            case "serve" -> serve(Integer.parseInt(args[1]));
            case "subscription-client" -> subscriptionClient(Integer.parseInt(args[1]));
            case "subscription-server" -> subscriptionServer(Integer.parseInt(args[1]));
            case "subscription-multi-client" -> subscriptionMultiClient(Integer.parseInt(args[1]));
            case "subscription-multi-server" -> subscriptionMultiServer(Integer.parseInt(args[1]));
            case "composition-client" -> compositionClient(Integer.parseInt(args[1]));
            case "reconnect-storage-server" -> reconnectStorageServer(Integer.parseInt(args[1]));
            case "reconnect-subscription-server" -> reconnectSubscriptionServer(Integer.parseInt(args[1]));
            default -> throw new IllegalArgumentException("unknown command: " + args[0]);
        }
    }

    private static void codec() throws Exception {
        BinaryEncoding encoding = new BinaryEncoding();
        HexFormat hex = HexFormat.of();
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            String[] parts = line.split("\\t", -1);
            if (parts.length != 2) {
                throw new IllegalArgumentException("expected name and hexadecimal input");
            }
            byte[] decoded = encoding.encode(encoding.decode(hex.parseHex(parts[1])));
            System.out.println(parts[0] + "\t" + hex.formatHex(decoded));
        }
    }

    private static void protobufCodec() throws Exception {
        BinaryEncoding binary = new BinaryEncoding();
        ProtobufEncoding protobuf = new ProtobufEncoding();
        HexFormat hex = HexFormat.of();
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            String[] parts = line.split("\\t", -1);
            if (parts.length != 3) {
                throw new IllegalArgumentException("expected name, input format and hexadecimal input");
            }
            Message message =
                    switch (parts[1]) {
                        case "binary" -> binary.decode(hex.parseHex(parts[2]));
                        case "protobuf" -> protobuf.decode(hex.parseHex(parts[2]));
                        default -> throw new IllegalArgumentException("unknown input format: " + parts[1]);
                    };
            System.out.println(parts[0] + "\t" + hex.formatHex(protobuf.encode(message)));
        }
    }

    private static void udpClient(int port) throws Exception {
        try (DatagramSocket socket = LoopbackUdp.bind()) {
            InetSocketAddress remoteAddress = new InetSocketAddress("127.0.0.1", port);
            UdpConnection udp = LoopbackUdp.connect(socket, remoteAddress);
            Thread receiver = Thread.ofVirtual().start(() -> LoopbackUdp.receiveLoop(socket, udp));
            MessageConnection connection = udp.apply(new BinaryEncoding());
            RemoteStorage remote = new RemoteStorage(connection, Duration.ofSeconds(15));
            try {
                runUdpClient(remote);
            } finally {
                remote.shutdown();
                connection.close();
                udp.close();
                socket.close();
                receiver.join();
            }
        }
    }

    private static void udpServer() throws Exception {
        try (DatagramSocket socket = LoopbackUdp.bind()) {
            int port = ((InetSocketAddress) socket.getLocalSocketAddress()).getPort();
            System.out.println(port);
            LoopbackUdp.Frame first = LoopbackUdp.receive(socket);
            UdpConnection udp = LoopbackUdp.connect(socket, first.remote());
            MessageConnection connection = udp.apply(new BinaryEncoding());
            DataMessageSplitter splitter = new DataMessageSplitter(connection);
            InMemoryStorage storage = new InMemoryStorage();
            HostedStorage hosted = new HostedStorage(storage, splitter);
            LoopbackUdp.deliver(udp, first.data());
            Thread receiver = Thread.ofVirtual().start(() -> LoopbackUdp.receiveLoop(socket, udp));
            new CountDownLatch(1).await();
        }
    }

    private static MessageConnection connect(TcpSocketConnection socket) {
        return socket.apply(new SyncByteLengthFraming()).apply(new BinaryEncoding());
    }

    private static void client(int port, boolean large) throws Exception {
        TcpSocketConnection socket = new TcpSocketClient("127.0.0.1", port).connect();
        MessageConnection connection = connect(socket);
        RemoteStorage remote = new RemoteStorage(connection, Duration.ofSeconds(15));
        try {
            if (large) {
                runLargeClient(remote);
            } else {
                runClient(remote);
            }
        } finally {
            remote.shutdown();
            connection.close();
            socket.close();
        }
    }

    private static void runClient(RemoteStorage remote) {
        Path path = Path.of("interop");
        remote.accept(scenarioTree(), path).join();
        SampleTree first = canonical(remote.tree(path, null, null, null, null).join());
        remote.delete(path, null, null, null, null).join();
        SampleTree second = remote.tree(path, null, null, null, null).join();
        System.out.println(treeJson(first));
        System.out.println(count(second));
    }

    private static void runUdpClient(RemoteStorage remote) {
        Path path = Path.of("interop");
        remote.accept(scenarioTree(), path).join();
        SampleTree first = readUdpUntil(remote, path, 3);
        System.out.println(treeJson(first));
        remote.delete(path, null, null, null, null).join();
        SampleTree second = readUdpUntil(remote, path, 0);
        System.out.println(count(second));
    }

    private static SampleTree readUdpUntil(RemoteStorage remote, Path path, int expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (true) {
            SampleTree tree = canonical(remote.tree(path, null, null, null, null).join());
            int actual = count(tree);
            if (actual == expected) {
                return tree;
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("timed out waiting for " + expected + " samples, got " + actual);
            }
            Thread.yield();
        }
    }

    private static void runLargeClient(RemoteStorage remote) {
        Path path = Path.of("interop-large");
        for (int start = 0; start < LARGE_SAMPLES; start += LARGE_CHUNK) {
            int end = Math.min(start + LARGE_CHUNK, LARGE_SAMPLES);
            remote.accept(new SampleTree(largeSamples(start, end)), path).join();
        }
        SampleTree first = canonical(remote.tree(path, null, null, null, null).join());
        remote.delete(path, null, null, null, null).join();
        SampleTree second = remote.tree(path, null, null, null, null).join();
        System.out.println(largeSummary(first));
        System.out.println(count(second));
    }

    private static void serve(int port) throws Exception {
        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
            System.out.println(server.getLocalPort());
            try (Socket socket = server.accept()) {
                TcpSocketConnection stream = new TcpSocketConnection(socket);
                MessageConnection decoded = connect(stream);
                DataMessageSplitter splitter = new DataMessageSplitter(decoded);
                InMemoryStorage storage = new InMemoryStorage();
                new HostedStorage(storage, splitter);
                CountDownLatch closed = new CountDownLatch(1);
                stream.onClose(closed::countDown);
                closed.await();
                splitter.shutdown();
                decoded.close();
                stream.close();
                storage.shutdown();
            }
        }
    }

    private static void subscriptionClient(int port) throws Exception {
        TcpSocketConnection socket = new TcpSocketClient("127.0.0.1", port).connect();
        MessageConnection connection = connect(socket);
        RemoteObservableStorage remote = new RemoteObservableStorage(
                connection, false, Duration.ofSeconds(15));
        Collector collector = new Collector();
        try {
            remote.setReceiver(collector).join();
            runSubscriptionScenario(remote, collector);
        } finally {
            connection.close();
            socket.close();
        }
    }

    private static void runSubscriptionScenario(RemoteObservableStorage remote, Collector collector)
            throws Exception {
        Path included = Path.of("a");
        Path excluded = Path.of("a", "x");
        Path deep = Path.of("a", "x", "deep");
        Path outside = Path.of("outside");
        Path storedPath = Path.of("a", "y");
        Path sentinel = Path.of("sentinel");

        remote.accept(valueTree(0), excluded).join();
        readBarrier(remote, excluded);
        remote.subscribe(included, null).join();
        readBarrier(remote, excluded);
        remote.accept(valueTree(1), excluded).join();
        waitForUpdates(collector, 1);
        remote.accept(valueTree(2), outside).join();
        readBarrier(remote, outside);
        remote.accept(valueTree(3), deep).join();
        waitForUpdates(collector, 2);
        SampleTree response = readBarrier(remote, excluded);
        remote.delete(excluded, null, null, null, null).join();
        readBarrier(remote, excluded);
        remote.unsubscribe(excluded, null).join();
        readBarrier(remote, excluded);
        remote.accept(valueTree(4), excluded).join();
        readBarrier(remote, excluded);
        remote.deleteRules(included, null).join();
        readBarrier(remote, included);
        remote.accept(valueTree(5), storedPath).join();
        SampleTree stored = readBarrier(remote, storedPath);
        remote.subscribe(sentinel, null).join();
        readBarrier(remote, sentinel);
        remote.accept(valueTree(6), sentinel).join();
        waitForUpdates(collector, 3);
        System.out.println(subscriptionResult(collector.updates, response, stored));
    }

    private static SampleTree readBarrier(RemoteObservableStorage remote, Path path) {
        return canonical(remote.tree(path, null, null, null, null).join());
    }

    private static void waitForUpdates(Collector collector, int expected) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (collector.updates.size() < expected) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("timed out waiting for " + expected + " updates");
            }
            Thread.sleep(5);
        }
    }

    private static SampleTree valueTree(long value) {
        return new SampleTree(Value.of(value), Instant.ofEpochSecond(0, value * 1_000L));
    }

    private static void compositionClient(int port) throws Exception {
        TcpSocketConnection socket = new TcpSocketClient("127.0.0.1", port).connect();
        MessageConnection connection = connect(socket);
        SynchronousStorage backing = new SynchronousStorage();
        try {
            ObservingStorage local = new ObservingStorage(backing);
            PeerRouter router = new PeerRouter();
            HostedObservableStorage hosted = new HostedObservableStorage(local, connection);
            router.setHosted(hosted);
            PeerEndpoint endpoint = new PeerEndpoint(connection, router);
            RemoteObservableStorage remote = new RemoteObservableStorage(
                    endpoint, false, Duration.ofSeconds(15));
            connection.setReceiver(router).join();
            CompositionCollector collector = new CompositionCollector();
            remote.setReceiver(collector).join();
            runCompositionScenario(remote, local, collector);
        } finally {
            connection.close();
            socket.close();
            backing.shutdown();
        }
    }

    private static void runCompositionScenario(
            RemoteObservableStorage remote, ObservingStorage local, CompositionCollector collector)
            throws Exception {
        Path ready = Path.of("root", "device", "ready");
        Path response = Path.of("root", "device", "resp");
        Path askResponse = Path.of("root", "device", "askResp");
        Path seen = Path.of("root", "device", "seen");
        Path storageRoot = Path.of("root", "storage");
        Path storagePath = Path.of("root", "storage", "x");
        for (Path path : List.of(ready, response, askResponse, seen, storageRoot)) {
            remote.subscribe(path, null).join();
        }
        readBarrier(remote, Path.of("root"));
        local.accept(valueTree(7), Path.of("root", "device", "x")).join();

        remote.accept(valueTree(0), Path.of("root", "device", "start")).join();
        collector.expect(ready, 0);
        remote.accept(valueTree(0), Path.of("root", "device", "cmd")).join();
        collector.expect(response, 1);
        remote.accept(valueTree(0), Path.of("root", "device", "ask")).join();
        collector.expect(askResponse, 7);
        local.accept(valueTree(9), Path.of("root", "device", "temp")).join();
        collector.expect(seen, 9);

        remote.accept(valueTree(2), storagePath).join();
        collector.expect(storagePath, 2);
        SampleTree stored = readBarrier(remote, storagePath);
        remote.delete(storagePath, null, null, null, null).join();
        SampleTree deleted = readBarrier(remote, storagePath);
        System.out.println(compositionResult(collector.updates, stored, deleted, seen));
    }

    private static void subscriptionServer(int port) throws Exception {
        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
            System.out.println(server.getLocalPort());
            try (Socket socket = server.accept()) {
                TcpSocketConnection stream = new TcpSocketConnection(socket);
                MessageConnection decoded = connect(stream);
                SynchronousStorage storage = new SynchronousStorage();
                ObservingStorage observable = new ObservingStorage(storage);
                HostedObservableStorage hosted = new HostedObservableStorage(observable, decoded);
                decoded.setReceiver(new SerialReceiver(hosted)).join();
                CountDownLatch closed = new CountDownLatch(1);
                stream.onClose(closed::countDown);
                closed.await();
                decoded.close();
                stream.close();
                storage.shutdown();
            }
        }
    }

    private static void subscriptionMultiClient(int port) throws Exception {
        TcpSocketConnection firstSocket = new TcpSocketClient("127.0.0.1", port).connect();
        TcpSocketConnection secondSocket = new TcpSocketClient("127.0.0.1", port).connect();
        MessageConnection firstConnection = connect(firstSocket);
        MessageConnection secondConnection = connect(secondSocket);
        RemoteObservableStorage first = new RemoteObservableStorage(
                firstConnection, false, Duration.ofSeconds(15));
        RemoteObservableStorage second = new RemoteObservableStorage(
                secondConnection, false, Duration.ofSeconds(15));
        Collector firstCollector = new Collector();
        Collector secondCollector = new Collector();
        try {
            first.setReceiver(firstCollector).join();
            second.setReceiver(secondCollector).join();
            Path x = Path.of("x");
            Path y = Path.of("y");
            Path z = Path.of("z");
            first.subscribe(x, null).join();
            readBarrier(first, x);
            second.subscribe(y, null).join();
            readBarrier(second, y);
            first.accept(valueTree(1), x).join();
            waitForUpdates(firstCollector, 1);
            second.accept(valueTree(2), y).join();
            waitForUpdates(secondCollector, 1);
            first.deleteRules(x, null).join();
            readBarrier(first, x);
            second.subscribe(x, null).join();
            readBarrier(second, x);
            second.accept(valueTree(3), x).join();
            waitForUpdates(secondCollector, 2);
            first.subscribe(z, null).join();
            readBarrier(first, z);
            first.accept(valueTree(4), z).join();
            waitForUpdates(firstCollector, 2);
            System.out.println(multiResult(firstCollector.updates, secondCollector.updates));
        } finally {
            firstConnection.close();
            secondConnection.close();
            firstSocket.close();
            secondSocket.close();
        }
    }

    private static void subscriptionMultiServer(int port) throws Exception {
        SynchronousStorage storage = new SynchronousStorage();
        MultiSubscriberStorage shared = new MultiSubscriberStorage(storage);
        List<MessageConnection> connections = new ArrayList<>();
        List<TcpSocketConnection> streams = new ArrayList<>();
        try (ServerSocket server = new ServerSocket()) {
            server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
            System.out.println(server.getLocalPort());
            CountDownLatch closed = new CountDownLatch(2);
            for (int index = 0; index < 2; index++) {
                Socket socket = server.accept();
                TcpSocketConnection stream = new TcpSocketConnection(socket);
                streams.add(stream);
                MessageConnection decoded = connect(stream);
                connections.add(decoded);
                StorageSubscription subscription = shared.createSubscription();
                HostedObservableStorage hosted = new HostedObservableStorage(subscription, decoded);
                decoded.setReceiver(new SerialReceiver(hosted)).join();
                stream.onClose(closed::countDown);
            }
            closed.await();
        } finally {
            for (MessageConnection connection : connections) {
                connection.close();
            }
            for (TcpSocketConnection stream : streams) {
                stream.close();
            }
            shared.shutdown();
            storage.shutdown();
        }
    }

    private static void reconnectStorageServer(int port) throws Exception {
        SynchronousStorage storage = new SynchronousStorage();
        try {
            runReconnectHost(port, socket -> openStorageHost(socket, storage));
        } finally {
            storage.shutdown();
        }
    }

    private static void reconnectSubscriptionServer(int port) throws Exception {
        SynchronousStorage storage = new SynchronousStorage();
        try {
            runReconnectHost(port, socket -> openSubscriptionHost(socket, storage));
        } finally {
            storage.shutdown();
        }
    }

    private static HostedConnection openStorageHost(Socket socket, SynchronousStorage storage)
            throws Exception {
        TcpSocketConnection stream = new TcpSocketConnection(socket);
        MessageConnection decoded = connect(stream);
        DataMessageSplitter splitter = new DataMessageSplitter(decoded);
        HostedStorage hosted = new HostedStorage(storage, splitter);
        splitter.setReceiver(new SerialReceiver(hosted)).join();
        return new HostedConnection(stream, decoded, splitter);
    }

    private static HostedConnection openSubscriptionHost(
            Socket socket, SynchronousStorage storage) throws Exception {
        TcpSocketConnection stream = new TcpSocketConnection(socket);
        MessageConnection decoded = connect(stream);
        ObservingStorage observable = new ObservingStorage(storage);
        HostedObservableStorage hosted = new HostedObservableStorage(observable, decoded);
        decoded.setReceiver(new SerialReceiver(hosted)).join();
        return new HostedConnection(stream, decoded, null);
    }

    private static ServerSocket bindLoopback(int port) throws Exception {
        ServerSocket server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), port));
        return server;
    }

    private static void runReconnectHost(int port, HostFactory factory) throws Exception {
        ServerSocket server = bindLoopback(port);
        int actualPort = server.getLocalPort();
        System.out.println(actualPort);
        HostedConnection first = factory.open(server.accept());
        BufferedReader reader = new BufferedReader(
                new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String command = reader.readLine();
        if (!"next".equals(command)) {
            throw new IllegalArgumentException("expected next command");
        }
        server.close();
        first.close();
        ServerSocket restarted = bindLoopback(actualPort);
        try {
            System.out.println("ready");
            HostedConnection second = factory.open(restarted.accept());
            second.awaitClosed();
            second.close();
        } finally {
            restarted.close();
        }
    }

    @FunctionalInterface
    private interface HostFactory {
        HostedConnection open(Socket socket) throws Exception;
    }

    private static final class HostedConnection {
        private final TcpSocketConnection stream;
        private final MessageConnection decoded;
        private final DataMessageSplitter splitter;
        private final CountDownLatch closed = new CountDownLatch(1);

        private HostedConnection(
                TcpSocketConnection stream,
                MessageConnection decoded,
                DataMessageSplitter splitter) {
            this.stream = stream;
            this.decoded = decoded;
            this.splitter = splitter;
            stream.onClose(closed::countDown);
        }

        private void awaitClosed() throws InterruptedException {
            closed.await();
        }

        private void close() throws InterruptedException {
            stream.close();
            if (splitter != null) {
                splitter.shutdown();
            }
            decoded.close();
            closed.await();
        }
    }

    private record Update(Path path, SampleTree tree) {
    }

    private static final class PeerRouter implements MessageReceiver {
        private volatile MessageReceiver hosted;
        private volatile MessageReceiver remote;

        private void setHosted(MessageReceiver hosted) {
            this.hosted = hosted;
        }

        private CompletableFuture<Void> setRemote(MessageReceiver remote) {
            this.remote = remote;
            return CompletableFuture.completedFuture(null);
        }

        private MessageReceiver remote() {
            return remote;
        }

        private CompletableFuture<Void> acceptRemote(Message message) {
            MessageReceiver receiver = remote;
            return receiver == null
                    ? CompletableFuture.completedFuture(null)
                    : receiver.accept(message);
        }

        @Override
        public CompletableFuture<Void> accept(Message message) {
            MessageReceiver receiver = hosted;
            if (receiver == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("hosted receiver is missing"));
            }
            if (message.type() == MessageType.DATA) {
                if (message.id() != null) {
                    return acceptRemote(message);
                }
                return CompletableFuture.allOf(
                        receiver.accept(message), acceptRemote(message));
            }
            return receiver.accept(message);
        }
    }

    private static final class PeerEndpoint implements MessageConnection {
        private final MessageConnection connection;
        private final PeerRouter router;

        private PeerEndpoint(MessageConnection connection, PeerRouter router) {
            this.connection = connection;
            this.router = router;
        }

        @Override
        public CompletableFuture<Void> send(Message message) {
            return connection.send(message);
        }

        @Override
        public CompletableFuture<Void> setReceiver(MessageReceiver receiver) {
            return router.setRemote(receiver);
        }

        @Override
        public CompletableFuture<MessageReceiver> getReceiver() {
            return CompletableFuture.completedFuture(router.remote());
        }

        @Override
        public boolean isOpen() {
            return connection.isOpen();
        }

        @Override
        public void onClose(Runnable callback) {
            connection.onClose(callback);
        }

        @Override
        public void close() {
            connection.close();
        }
    }

    private static final class CompositionCollector implements Receiver {
        private final List<Update> updates = new CopyOnWriteArrayList<>();
        private final LinkedBlockingQueue<Update> pending = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<Void> accept(SampleTree tree, Path path) {
            Update update = new Update(path, tree);
            updates.add(update);
            pending.add(update);
            return CompletableFuture.completedFuture(null);
        }

        private void expect(Path path, long value) throws InterruptedException {
            Update update = pending.poll(15, TimeUnit.SECONDS);
            if (update == null) {
                throw new AssertionError("timed out waiting for " + path);
            }
            if (!update.path().equals(path)) {
                throw new AssertionError("expected update for " + path + ", got " + update.path());
            }
            Long actual = update.tree().samples().size() == 1
                    ? update.tree().samples().get(0).value().integerValue()
                    : null;
            if (!Long.valueOf(value).equals(actual)) {
                throw new AssertionError("expected " + value + " at " + path + ", got " + actual);
            }
        }
    }

    private static final class Collector implements Receiver {
        private final List<Update> updates = new CopyOnWriteArrayList<>();

        @Override
        public CompletableFuture<Void> accept(SampleTree tree, Path path) {
            updates.add(new Update(path, tree));
            return CompletableFuture.completedFuture(null);
        }
    }

    static final class SerialReceiver implements MessageReceiver {
        private final MessageReceiver receiver;
        private CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);

        SerialReceiver(MessageReceiver receiver) {
            this.receiver = receiver;
        }

        @Override
        public synchronized CompletableFuture<Void> accept(Message message) {
            tail = tail.thenCompose(ignored -> receiver.accept(message));
            return tail;
        }
    }

    static final class SynchronousStorage extends InMemoryStorage {
        @Override
        public CompletableFuture<Void> accept(SampleTree tree, Path path) {
            super.accept(tree, path).join();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> accept(List<Sample> samples, Path path) {
            super.accept(samples, path).join();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<SampleTree> tree(
                Path path, Instant start, Instant end, Long depth, Long limitPerNode) {
            return CompletableFuture.completedFuture(
                    super.tree(path, start, end, depth, limitPerNode).join());
        }

        @Override
        public CompletableFuture<Void> delete(
                Path path, Instant start, Instant end, Long depth, Long limitPerNode) {
            super.delete(path, start, end, depth, limitPerNode).join();
            return CompletableFuture.completedFuture(null);
        }
    }

    private static SampleTree scenarioTree() {
        SampleTree tree = new SampleTree(List.of(
                new Sample(Value.of(10), Instant.ofEpochSecond(1)),
                new Sample(Value.of(20), Instant.ofEpochSecond(2))
        ));
        tree.children.put("child", new SampleTree(Value.of(30), Instant.ofEpochSecond(3)));
        return tree;
    }

    private static List<Sample> largeSamples(int start, int end) {
        List<Sample> samples = new ArrayList<>(end - start);
        for (int index = start; index < end; index++) {
            samples.add(new Sample(
                    Value.of(index),
                    Instant.ofEpochSecond(1_700_000_000L + index)
            ));
        }
        return samples;
    }

    private static SampleTree canonical(SampleTree tree) {
        return ascending(tree).tree(null, null, null, null);
    }

    private static SampleTree ascending(SampleTree tree) {
        SampleTree sorted = new SampleTree(new ArrayList<>(tree.samples()));
        sorted.samples().sort(null);
        for (Map.Entry<String, SampleTree> entry : tree.children.entrySet()) {
            sorted.children.put(entry.getKey(), ascending(entry.getValue()));
        }
        return sorted;
    }

    private static int count(SampleTree tree) {
        int result = tree.samples().size();
        for (SampleTree child : tree.children.values()) {
            result += count(child);
        }
        return result;
    }

    private static String integerValue(Value value) {
        Long integer = value.integerValue();
        if (integer == null) {
            throw new IllegalArgumentException("expected an integer value");
        }
        return integer.toString();
    }

    private static String timestamp(Sample sample) {
        Instant time = sample.timestamp();
        if (time == null) {
            return "null";
        }
        return Double.toString(time.getEpochSecond() + time.getNano() / 1_000_000_000.0);
    }

    private static String quoted(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String pathJson(Path path) {
        StringBuilder result = new StringBuilder("[");
        for (int index = 0; index < path.size(); index++) {
            if (index > 0) {
                result.append(',');
            }
            result.append(quoted(path.get(index)));
        }
        return result.append(']').toString();
    }

    private static String valuesJson(SampleTree tree) {
        StringBuilder result = new StringBuilder("[");
        for (int index = 0; index < tree.samples().size(); index++) {
            if (index > 0) {
                result.append(',');
            }
            result.append(integerValue(tree.samples().get(index).value()));
        }
        return result.append(']').toString();
    }

    private static String updatesJson(List<Update> updates) {
        StringBuilder result = new StringBuilder("[");
        for (int index = 0; index < updates.size(); index++) {
            if (index > 0) {
                result.append(',');
            }
            Update update = updates.get(index);
            result.append("{\"path\":")
                    .append(pathJson(update.path()))
                    .append(",\"values\":")
                    .append(valuesJson(update.tree()))
                    .append('}');
        }
        return result.append(']').toString();
    }

    private static String compositionResult(
            List<Update> updates, SampleTree stored, SampleTree deleted, Path seen) {
        long seenCount = updates.stream().filter(update -> update.path().equals(seen)).count();
        return "{\"updates\":" + updatesJson(updates)
                + ",\"stored\":" + valuesJson(stored)
                + ",\"deleted\":" + valuesJson(deleted)
                + ",\"seenCount\":" + seenCount + "}";
    }

    private static String subscriptionResult(
            List<Update> updates, SampleTree response, SampleTree stored) {
        return "{\"updates\":" + updatesJson(updates)
                + ",\"response\":" + valuesJson(response)
                + ",\"stored\":" + valuesJson(stored) + "}";
    }

    private static String multiResult(List<Update> first, List<Update> second) {
        return "{\"first\":" + updatesJson(first)
                + ",\"second\":" + updatesJson(second) + "}";
    }

    private static String treeJson(SampleTree tree) {
        StringBuilder result = new StringBuilder("{\"samples\":[");
        for (int index = 0; index < tree.samples().size(); index++) {
            if (index > 0) {
                result.append(',');
            }
            Sample sample = tree.samples().get(index);
            result.append("{\"value\":")
                    .append(integerValue(sample.value()))
                    .append(",\"time\":")
                    .append(timestamp(sample))
                    .append('}');
        }
        result.append("],\"children\":{");
        int index = 0;
        for (Map.Entry<String, SampleTree> entry : new TreeMap<>(tree.children).entrySet()) {
            if (index > 0) {
                result.append(',');
            }
            result.append('"').append(entry.getKey()).append("\":").append(treeJson(entry.getValue()));
            index++;
        }
        return result.append("}}").toString();
    }

    private static String largeSummary(SampleTree tree) {
        StringBuilder result = new StringBuilder("{\"count\":")
                .append(count(tree))
                .append(",\"values\":[");
        for (int index = 0; index < tree.samples().size(); index++) {
            if (index > 0) {
                result.append(',');
            }
            result.append(integerValue(tree.samples().get(index).value()));
        }
        return result.append("]}").toString();
    }
}
