package io.activej.net.socket.udp;

import io.activej.bytebuf.ByteBuf;
import io.activej.bytebuf.ByteBufPool;
import io.activej.promise.Promise;
import io.activej.reactor.Reactor;
import io.activej.reactor.net.DatagramSocketSettings;
import io.activej.reactor.nio.NioReactor;
import io.activej.test.rules.ByteBufRule;
import io.activej.test.rules.EventloopRule;
import org.junit.ClassRule;
import org.junit.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.DatagramChannel;
import java.nio.channels.UnresolvedAddressException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static io.activej.promise.TestUtils.await;
import static io.activej.test.TestUtils.assertCompleteFn;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertTrue;

public final class UdpSocketTest {
	private static final InetSocketAddress SERVER_ADDRESS = new InetSocketAddress("localhost", 45555);

	@ClassRule
	public static final EventloopRule eventloopRule = new EventloopRule();

	@ClassRule
	public static final ByteBufRule byteBufRule = new ByteBufRule();

	private final byte[] bytesToSend = {-127, 100, 0, 5, 11, 13, 17, 99};

	@Test
	public void testEchoUdpServer() throws IOException {
		DatagramChannel serverDatagramChannel = NioReactor.createDatagramChannel(DatagramSocketSettings.create(), SERVER_ADDRESS, null);

		UdpSocket.connect(Reactor.getCurrentReactor(), serverDatagramChannel)
			.then(serverSocket -> serverSocket.receive()
				.then(serverSocket::send)
				.whenComplete(serverSocket::close))
			.whenComplete(assertCompleteFn());

		DatagramChannel clientDatagramChannel = NioReactor.createDatagramChannel(DatagramSocketSettings.create(), null, null);

		Promise<UdpSocket> promise = UdpSocket.connect(Reactor.getCurrentReactor(), clientDatagramChannel)
			.whenComplete(assertCompleteFn(clientSocket -> {

				clientSocket.send(UdpPacket.of(ByteBuf.wrapForReading(bytesToSend), SERVER_ADDRESS))
					.whenComplete(assertCompleteFn());

				clientSocket.receive()
					.whenComplete(clientSocket::close)
					.whenComplete(assertCompleteFn(packet -> {
						byte[] message = packet.getBuf().asArray();

						assertArrayEquals(bytesToSend, message);

						System.out.println("message = " + Arrays.toString(message));
					}));
			}));

		await(promise);
	}

	@Test
	public void testSendTooLargePacket() throws IOException {
		// more than fits into a UDP datagram, over IPv4 and over IPv6
		List<Promise<Void>> sent = send(packet(65_536, SERVER_ADDRESS), packet(1, SERVER_ADDRESS));

		assertThat(sent.get(0).getException(), instanceOf(IOException.class));
		assertTrue(sent.get(1).isResult());
	}

	@Test
	public void testSendToUnresolvedAddress() throws IOException {
		InetSocketAddress unresolved = InetSocketAddress.createUnresolved("no.such.host", 53);
		List<Promise<Void>> sent = send(packet(1, unresolved), packet(1, SERVER_ADDRESS));

		assertThat(sent.get(0).getException(), instanceOf(UnresolvedAddressException.class));
		assertTrue(sent.get(1).isResult());
	}

	@Test
	public void testSendEmptyPacket() throws IOException {
		List<Promise<Void>> sent = send(packet(0, SERVER_ADDRESS), packet(1, SERVER_ADDRESS));

		assertTrue(sent.get(0).isResult());
		assertTrue(sent.get(1).isResult());
	}

	/**
	 * Sends the packets one after the other. The send buffer of a new socket has room for these few packets,
	 * so each promise is complete when {@link UdpSocket#send} returns.
	 */
	private static List<Promise<Void>> send(UdpPacket... packets) throws IOException {
		DatagramChannel channel = NioReactor.createDatagramChannel(DatagramSocketSettings.create(), null, null);
		UdpSocket socket = UdpSocket.connect(Reactor.getCurrentReactor(), channel).getResult();
		try {
			return Stream.of(packets).map(socket::send).toList();
		} finally {
			socket.close();
		}
	}

	private static UdpPacket packet(int size, InetSocketAddress address) {
		// from the pool, so that byteBufRule notices a packet that was not recycled
		ByteBuf buf = ByteBufPool.allocate(size);
		buf.put(new byte[size]);
		return UdpPacket.of(buf, address);
	}
}
