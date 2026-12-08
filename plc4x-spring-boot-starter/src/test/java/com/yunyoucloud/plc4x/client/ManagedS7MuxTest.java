package com.yunyoucloud.plc4x.client;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import org.apache.plc4x.java.api.PlcConnection;
import org.apache.plc4x.java.s7.readwrite.configuration.S7Configuration;
import org.apache.plc4x.java.s7.readwrite.protocol.S7HPlcConnection;
import org.apache.plc4x.java.s7.readwrite.protocol.S7HMuxImpl;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Objects;
import java.nio.channels.ClosedChannelException;

import static org.junit.jupiter.api.Assertions.*;

/**
 * 使用实际驱动安装的多路复用器验证报文转发和缓冲区所有权，不连接现场设备。
 */
class ManagedS7MuxTest {

	@Test
	void continuousSendingDoesNotAccumulateVirtualOutboundBuffers() throws Exception {
		try (final Fixture fixture = new Fixture()) {
			for (int index = 0; index < 100000; index++) {
				fixture.sendAndReceive(index);
			}
			assertEquals(0, fixture.virtual.outboundMessages().size());
			assertEquals(0, fixture.transport.outboundMessages().size());
		}
	}

	@Test
	void physicalReconnectsDoNotAccumulateVirtualOutboundBuffers() throws Exception {
		try (final Fixture fixture = new Fixture()) {
			for (int cycle = 0; cycle < 20; cycle++) {
				fixture.sendAndReceive(cycle);
				fixture.transport.finishAndReleaseAll();
				fixture.transport = new EmbeddedChannel(fixture.mux);
				fixture.mux.setPrimaryChannel(fixture.transport);
				fixture.sendAndReceive(cycle + 100);
				assertEquals(0, fixture.virtual.outboundMessages().size());
			}
		}
	}

	@Test
	void secondaryTransportStillTakesOverAfterPrimaryDisconnect() throws Exception {
		try (final Fixture fixture = new Fixture()) {
			final EmbeddedChannel secondary = new EmbeddedChannel(fixture.mux);
			try {
				fixture.mux.setSecondaryChannel(secondary);
				fixture.sendAndReceive(1);
				fixture.transport.finishAndReleaseAll();
				fixture.transport = secondary;
				fixture.sendAndReceive(2);
				assertEquals(0, fixture.virtual.outboundMessages().size());
			} finally {
				secondary.finishAndReleaseAll();
			}
		}
	}

	@Test
	void absentTransportReleasesInputWithoutCreatingAnOutboundQueue() throws Exception {
		try (final Fixture fixture = new Fixture(false)) {
			final ByteBuf input = ByteBufAllocator.DEFAULT.buffer(4).writeInt(42);
			assertThrows(ClosedChannelException.class, () -> fixture.virtual.writeOutbound(input));
			assertEquals(0, input.refCnt());
			assertEquals(0, fixture.virtual.outboundMessages().size());
		}
	}

	@Test
	void closedTransportReleasesInputWithoutRetainingVirtualCopies() throws Exception {
		try (final Fixture fixture = new Fixture()) {
			fixture.sendAndReceive(1);
			fixture.transport.finishAndReleaseAll();
			final ByteBuf input = ByteBufAllocator.DEFAULT.buffer(4).writeInt(42);
			assertThrows(ClosedChannelException.class, () -> fixture.virtual.writeOutbound(input));
			assertEquals(0, input.refCnt());
			assertEquals(0, fixture.virtual.outboundMessages().size());
			assertEquals(0, fixture.transport.outboundMessages().size());
		}
	}

	@Test
	void inboundResponseStillReachesVirtualProtocolAndCanBeReleased() throws Exception {
		try (final Fixture fixture = new Fixture()) {
			fixture.sendAndReceive(1);
			final ByteBuf input = ByteBufAllocator.DEFAULT.buffer(4).writeInt(42);
			fixture.transport.writeInbound(input);
			assertEquals(0, input.refCnt());
			final ByteBuf response = fixture.virtual.readInbound();
			assertNotNull(response);
			try {
				assertEquals(42, response.readInt());
			} finally {
				response.release();
			}
			assertEquals(0, response.refCnt());
			assertEquals(0, fixture.virtual.inboundMessages().size());
		}
	}

	private static final class Fixture implements AutoCloseable {
		private final PlcConnection connection;
		private final S7HMuxImpl mux;
		private final EmbeddedChannel virtual;
		private EmbeddedChannel transport;

		private Fixture() throws Exception {
			this(true);
		}

		private Fixture(final boolean withTransport) throws Exception {
			connection = new ManagedS7Driver().getConnection("s7://127.0.0.1:1102?remote-rack=0&remote-slot=1");
			mux = (S7HMuxImpl) ReflectionTestUtils.getField(connection, S7HPlcConnection.class, "s7hmux");
			virtual = new EmbeddedChannel(mux);
			mux.setEmbededhannel(virtual, new S7Configuration());
			if (withTransport) {
				transport = new EmbeddedChannel(mux);
				mux.setPrimaryChannel(transport);
			}
		}

		private void sendAndReceive(final int value) {
			final ByteBuf input = ByteBufAllocator.DEFAULT.buffer(4).writeInt(value);
			virtual.writeOutbound(input);
			assertEquals(0, input.refCnt());
			final ByteBuf sent = transport.readOutbound();
			assertNotNull(sent);
			try {
				assertEquals(value, sent.readInt());
			} finally {
				sent.release();
			}
			assertEquals(0, sent.refCnt());
		}

		@Override
		public void close() throws Exception {
			try {
				virtual.finishAndReleaseAll();
			} finally {
				if (Objects.nonNull(transport)) {
					transport.finishAndReleaseAll();
				}
				PlcConnectionCleaner.close(connection);
			}
		}
	}
}
