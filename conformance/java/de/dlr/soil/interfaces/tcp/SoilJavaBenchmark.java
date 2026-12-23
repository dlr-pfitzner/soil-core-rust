package de.dlr.soil.interfaces.tcp;

import de.dlr.soil.connection.HostedStorage;
import de.dlr.soil.connection.RemoteStorage;
import de.dlr.soil.data.Path;
import de.dlr.soil.data.Sample;
import de.dlr.soil.data.SampleTree;
import de.dlr.soil.data.Value;
import de.dlr.soil.encoding.binary.BinaryEncoding;
import de.dlr.soil.framing.SyncByteLengthFraming;
import de.dlr.soil.messaging.Message;
import de.dlr.soil.messaging.MessageConnection;
import de.dlr.soil.messaging.MessageReceiver;
import de.dlr.soil.messaging.MessageType;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class SoilJavaBenchmark {
    private static final int RESPONSE_SAMPLES_PER_MESSAGE = 5957;
    private static final String[] SCENARIOS = {
        "small_sequential", "large", "nested_large", "mixed",
        "reads_sequential", "reads_pipelined"
    };

    private SoilJavaBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("self-test")) {
            selfTest();
            return;
        }
        Config config = Config.parse(args);
        System.out.println(measurementsJson(config));
    }

    private static MessageConnection connect(TcpSocketConnection socket) {
        return socket.apply(new SyncByteLengthFraming()).apply(new BinaryEncoding());
    }

    private static ServerSocket bindLoopback() throws Exception {
        ServerSocket server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
        return server;
    }

    private static final class BenchmarkResponseSplitter implements MessageConnection {
        private final MessageConnection connection;

        private BenchmarkResponseSplitter(MessageConnection connection) {
            this.connection = connection;
        }

        @Override
        public CompletableFuture<Void> send(Message message) {
            List<Message> messages = split(message);
            CompletableFuture<Void> result = CompletableFuture.completedFuture(null);
            for (Message part : messages) {
                result = result.thenCompose(ignored -> connection.send(part));
            }
            return result;
        }

        @Override
        public CompletableFuture<Void> setReceiver(MessageReceiver receiver) {
            return connection.setReceiver(receiver);
        }

        @Override
        public CompletableFuture<MessageReceiver> getReceiver() {
            return connection.getReceiver();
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

    private static List<Message> split(Message message) {
        if (message.type() != MessageType.DATA
                || message.id() == null
                || (message.tree().samples().size() <= RESPONSE_SAMPLES_PER_MESSAGE
                    && message.tree().children.isEmpty())) {
            return List.of(message);
        }
        List<Message> parts = new ArrayList<>();
        flatten(message.tree(), message.path(), message.id(), parts);
        long totalMessages = parts.size();
        List<Message> result = new ArrayList<>(parts.size());
        for (Message part : parts) {
            result.add(Message.tree(part.tree(), part.path(), part.id(), totalMessages));
        }
        return result;
    }

    private static void flatten(SampleTree tree, Path path, Long id, List<Message> parts) {
        List<Sample> samples = tree.samples();
        if (samples.isEmpty() && tree.children.isEmpty()) {
            parts.add(Message.tree(tree, path, id, 1L));
        } else {
            for (int start = 0; start < samples.size(); start += RESPONSE_SAMPLES_PER_MESSAGE) {
                int end = Math.min(start + RESPONSE_SAMPLES_PER_MESSAGE, samples.size());
                parts.add(Message.samples(samples.subList(start, end), path, id, 1L));
            }
        }
        for (Map.Entry<String, SampleTree> child : tree.children.entrySet()) {
            flatten(child.getValue(), path.appending(child.getKey()), id, parts);
        }
    }

    private static final class BenchmarkConnection implements AutoCloseable {
        private final RemoteStorage remote;
        private final TcpSocketConnection clientStream;
        private final MessageConnection clientConnection;
        private final ServerSocket server;
        private final Thread hostThread;
        private final SoilJavaInterop.SynchronousStorage storage;
        private final AtomicReference<Throwable> hostError;

        private BenchmarkConnection(
                RemoteStorage remote,
                TcpSocketConnection clientStream,
                MessageConnection clientConnection,
                ServerSocket server,
                Thread hostThread,
                SoilJavaInterop.SynchronousStorage storage,
                AtomicReference<Throwable> hostError) {
            this.remote = remote;
            this.clientStream = clientStream;
            this.clientConnection = clientConnection;
            this.server = server;
            this.hostThread = hostThread;
            this.storage = storage;
            this.hostError = hostError;
        }

        private static BenchmarkConnection connect() throws Exception {
            ServerSocket server = bindLoopback();
            SoilJavaInterop.SynchronousStorage storage = new SoilJavaInterop.SynchronousStorage();
            AtomicReference<Throwable> hostError = new AtomicReference<>();
            CountDownLatch hostClosed = new CountDownLatch(1);
            CountDownLatch ready = new CountDownLatch(1);
            Thread hostThread = Thread.startVirtualThread(() -> {
                try (Socket socket = server.accept()) {
                    socket.setTcpNoDelay(true);
                    TcpSocketConnection stream = new TcpSocketConnection(socket);
                    MessageConnection decoded = SoilJavaBenchmark.connect(stream);
                    BenchmarkResponseSplitter splitter = new BenchmarkResponseSplitter(decoded);
                    HostedStorage hosted = new HostedStorage(storage, splitter);
                    splitter.setReceiver(new SoilJavaInterop.SerialReceiver(hosted)).join();
                    stream.onClose(hostClosed::countDown);
                    ready.countDown();
                    hostClosed.await();
                    splitter.close();
                    stream.close();
                } catch (Throwable error) {
                    hostError.set(error);
                    ready.countDown();
                    hostClosed.countDown();
                }
            });
            Socket socket = new Socket("127.0.0.1", server.getLocalPort());
            if (!ready.await(30, TimeUnit.SECONDS)) {
                throw new AssertionError("Java benchmark host did not become ready");
            }
            if (hostError.get() != null) {
                throw new AssertionError("Java benchmark host failed", hostError.get());
            }
            socket.setTcpNoDelay(true);
            TcpSocketConnection clientStream = new TcpSocketConnection(socket);
            MessageConnection clientConnection = SoilJavaBenchmark.connect(clientStream);
            RemoteStorage remote = new RemoteStorage(clientConnection, Duration.ofSeconds(30));
            return new BenchmarkConnection(
                    remote, clientStream, clientConnection, server, hostThread, storage, hostError);
        }

        @Override
        public void close() throws IOException {
            remote.shutdown();
            clientConnection.close();
            clientStream.close();
            try {
                hostThread.join(30_000);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while stopping Java benchmark host", error);
            }
            server.close();
            storage.shutdown();
            if (hostThread.isAlive()) {
                throw new AssertionError("Java benchmark host did not stop");
            }
            if (hostError.get() != null) {
                throw new AssertionError("Java benchmark host failed", hostError.get());
            }
        }
    }

    private static final class Config {
        private int iterations = 7;
        private int warmup = 2;
        private int smallDevices = 100;
        private int largeSamples = 6000;
        private String scenario = "all";

        private static Config parse(String[] args) {
            Config config = new Config();
            for (int index = 0; index < args.length; index += 2) {
                if (index + 1 >= args.length) {
                    throw new IllegalArgumentException("missing value for " + args[index]);
                }
                String argument = args[index];
                String value = args[index + 1];
                switch (argument) {
                    case "--iterations" -> config.iterations = Integer.parseInt(value);
                    case "--warmup" -> config.warmup = Integer.parseInt(value);
                    case "--small-devices" -> config.smallDevices = Integer.parseInt(value);
                    case "--large-samples" -> config.largeSamples = Integer.parseInt(value);
                    case "--scenario" -> config.scenario = value;
                    default -> throw new IllegalArgumentException("unknown argument " + argument);
                }
            }
            if (config.iterations <= 0) {
                throw new IllegalArgumentException("iterations must be greater than zero");
            }
            if (config.warmup < 0) {
                throw new IllegalArgumentException("warmup must not be negative");
            }
            if (config.smallDevices <= 0 || config.largeSamples <= 0) {
                throw new IllegalArgumentException("workload sizes must be greater than zero");
            }
            if (!config.scenario.equals("all") && !List.of(SCENARIOS).contains(config.scenario)) {
                throw new IllegalArgumentException("unknown scenario " + config.scenario);
            }
            return config;
        }

        private boolean enabled(String scenario) {
            return this.scenario.equals("all") || this.scenario.equals(scenario);
        }
    }

    private static Path devicePath(int index) {
        return Path.of("devices", "device-" + index);
    }

    private static Path largePath() {
        return Path.of("large");
    }

    private static Path nestedPath() {
        return Path.of("nested");
    }

    private static Path nestedChildPath(int index) {
        return Path.of("nested", "child-" + index);
    }

    private static List<int[]> nestedLayout(int total) {
        int children = Math.min(40, total);
        int base = total / children;
        int remainder = total % children;
        List<int[]> result = new ArrayList<>(children);
        for (int index = 0; index < children; index++) {
            result.add(new int[] {
                index,
                index * base + Math.min(index, remainder),
                base + (index < remainder ? 1 : 0)
            });
        }
        return result;
    }

    private static List<Sample> largeSamples(int start, int end) {
        List<Sample> samples = new ArrayList<>(end - start);
        for (int index = start; index < end; index++) {
            samples.add(new Sample(
                    Value.of(index), Instant.ofEpochSecond(1_700_000_000L + index)));
        }
        return samples;
    }

    private static void writeSmall(RemoteStorage remote, int index) {
        remote.accept(
                new SampleTree(
                        Value.of(index), Instant.ofEpochSecond(1_800_000_000L + index)),
                devicePath(index)
        ).join();
    }

    private static void assertSmall(SampleTree tree, int index) {
        List<Long> values = tree.samples().stream()
                .map(sample -> sample.value().integerValue())
                .toList();
        if (values.size() != 1 || values.getFirst() != index) {
            throw new AssertionError(
                    "unexpected small result at device " + index
                            + ": values=" + values + ", children=" + tree.children.keySet());
        }
    }

    private static void readSmall(RemoteStorage remote, int index) {
        assertSmall(remote.tree(devicePath(index), null, null, null, null).join(), index);
    }

    private static void smallDevice(RemoteStorage remote, int index) {
        writeSmall(remote, index);
        readSmall(remote, index);
    }

    private static void writeLargeChunk(RemoteStorage remote, Path path, int start, int end) {
        remote.accept(new SampleTree(largeSamples(start, end)), path).join();
    }

    private static void writeLarge(RemoteStorage remote, Path path, int total, int chunk) {
        for (int start = 0; start < total; start += chunk) {
            writeLargeChunk(remote, path, start, Math.min(start + chunk, total));
        }
    }

    private static int count(SampleTree tree) {
        int result = tree.samples().size();
        for (SampleTree child : tree.children.values()) {
            result += count(child);
        }
        return result;
    }

    private static void readLarge(RemoteStorage remote, Path path, int expected) {
        SampleTree tree = remote.tree(path, null, null, null, null).join();
        if (count(tree) != expected) {
            throw new AssertionError("expected " + expected + " samples, got " + count(tree));
        }
    }

    private static void smallSequential(Config config) throws Exception {
        try (BenchmarkConnection connection = BenchmarkConnection.connect()) {
            for (int index = 0; index < config.smallDevices; index++) {
                smallDevice(connection.remote, index);
            }
        }
    }

    private static void large(Config config) throws Exception {
        try (BenchmarkConnection connection = BenchmarkConnection.connect()) {
            Path path = largePath();
            writeLarge(connection.remote, path, config.largeSamples, 128);
            readLarge(connection.remote, path, config.largeSamples);
        }
    }

    private static void nestedLarge(Config config) throws Exception {
        try (BenchmarkConnection connection = BenchmarkConnection.connect()) {
            List<int[]> layout = nestedLayout(config.largeSamples);
            for (int[] item : layout) {
                int child = item[0];
                int start = item[1];
                int count = item[2];
                Path path = nestedChildPath(child);
                for (int offset = 0; offset < count; offset += 128) {
                    int chunkStart = start + offset;
                    writeLargeChunk(
                            connection.remote,
                            path,
                            chunkStart,
                            Math.min(chunkStart + 128, start + count));
                }
            }
            SampleTree tree = connection.remote.tree(
                    nestedPath(), null, null, null, null).join();
            if (count(tree) != config.largeSamples || tree.children.size() != layout.size()) {
                throw new AssertionError("unexpected nested tree size");
            }
            for (int[] item : layout) {
                SampleTree child = tree.children.get("child-" + item[0]);
                if (child == null || count(child) != item[2]) {
                    throw new AssertionError("unexpected nested child " + item[0]);
                }
            }
        }
    }

    private static void mixed(Config config) throws Exception {
        try (BenchmarkConnection connection = BenchmarkConnection.connect()) {
            Path path = largePath();
            int mixedSmall = Math.min(config.smallDevices, 48);
            int smallIndex = 0;
            for (int start = 0; start < config.largeSamples; start += 256) {
                int end = Math.min(start + 256, config.largeSamples);
                writeLargeChunk(connection.remote, path, start, end);
                for (int count = 0; count < 2 && smallIndex < mixedSmall; count++) {
                    smallDevice(connection.remote, smallIndex);
                    smallIndex++;
                }
            }
            while (smallIndex < mixedSmall) {
                smallDevice(connection.remote, smallIndex);
                smallIndex++;
            }
            readLarge(connection.remote, path, config.largeSamples);
        }
    }

    private static void reads(Config config, boolean pipelined) throws Exception {
        try (BenchmarkConnection connection = BenchmarkConnection.connect()) {
            for (int index = 0; index < config.smallDevices; index++) {
                writeSmall(connection.remote, index);
            }
            if (pipelined) {
                List<CompletableFuture<SampleTree>> reads = new ArrayList<>();
                for (int index = 0; index < config.smallDevices; index++) {
                    reads.add(connection.remote.tree(devicePath(index), null, null, null, null));
                }
                CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new)).join();
                for (int index = 0; index < config.smallDevices; index++) {
                    assertSmall(reads.get(index).join(), index);
                }
            } else {
                for (int index = 0; index < config.smallDevices; index++) {
                    readSmall(connection.remote, index);
                }
            }
        }
    }

    private static void runScenario(Config config, String scenario) throws Exception {
        switch (scenario) {
            case "small_sequential" -> smallSequential(config);
            case "large" -> large(config);
            case "nested_large" -> nestedLarge(config);
            case "mixed" -> mixed(config);
            case "reads_sequential" -> reads(config, false);
            case "reads_pipelined" -> reads(config, true);
            default -> throw new IllegalArgumentException("unknown scenario " + scenario);
        }
    }

    private static List<Double> measure(Config config, String scenario) throws Exception {
        for (int index = 0; index < config.warmup; index++) {
            runScenario(config, scenario);
        }
        List<Double> durations = new ArrayList<>(config.iterations);
        for (int index = 0; index < config.iterations; index++) {
            long started = System.nanoTime();
            runScenario(config, scenario);
            durations.add((System.nanoTime() - started) / 1_000.0);
        }
        return durations;
    }

    private static String measurementsJson(Config config) throws Exception {
        StringBuilder result = new StringBuilder("{");
        boolean firstScenario = true;
        for (String scenario : SCENARIOS) {
            if (!config.enabled(scenario)) {
                continue;
            }
            if (!firstScenario) {
                result.append(',');
            }
            firstScenario = false;
            result.append('"').append(scenario).append("\":[");
            List<Double> durations = measure(config, scenario);
            for (int index = 0; index < durations.size(); index++) {
                if (index > 0) {
                    result.append(',');
                }
                result.append(Double.toString(durations.get(index)));
            }
            result.append(']');
        }
        return result.append('}').toString();
    }

    private static void selfTest() {
        Message message = Message.samples(
                largeSamples(0, 6000), largePath(), 7L, 1L);
        List<Message> parts = split(message);
        if (parts.size() != 2
                || parts.get(0).tree().samples().size() != 5957
                || parts.get(1).tree().samples().size() != 43
                || parts.get(0).count() != 2
                || parts.get(1).count() != 2
                || parts.get(0).id() != 7
                || parts.get(1).id() != 7) {
            throw new AssertionError("unexpected response split");
        }
        SampleTree nested = new SampleTree();
        for (int child = 0; child < 40; child++) {
            nested.children.put(
                    "child-" + child,
                    new SampleTree(largeSamples(child * 150, (child + 1) * 150)));
        }
        List<Message> nestedParts = split(Message.tree(nested, nestedPath(), 7L, 1L));
        if (nestedParts.size() != 40
                || nestedParts.stream().mapToInt(part -> count(part.tree())).sum() != 6000
                || nestedParts.stream().anyMatch(part -> part.count() != 40 || part.id() != 7)) {
            throw new AssertionError("unexpected nested response split");
        }
        Message independent = Message.samples(largeSamples(0, 6000), largePath());
        if (split(independent).size() != 1) {
            throw new AssertionError("independent data must not be split");
        }
        System.out.println("ok Java benchmark response splitter");
    }
}
