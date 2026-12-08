package org.apache.plc4x.java.s7.readwrite.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelPromise;
import org.springframework.util.ReflectionUtils;

import java.lang.reflect.Field;
import java.nio.channels.ClosedChannelException;
import java.util.Objects;

/**
 * 虚拟通道只向实际 TCP 通道转发，避免上游额外输出的副本在虚拟出站队列中无限积压。
 */
@ChannelHandler.Sharable
public final class ManagedS7Mux extends S7HMuxImpl {

	/**
	 * 在连接开始前替换多路复用器，主备通道继续共享同一实例及上游切换逻辑。
	 */
	public static void install(final S7HPlcConnection connection) {
		final Field field = ReflectionUtils.findField(S7HPlcConnection.class, "s7hmux");
		if (Objects.isNull(field)) {
			throw new IllegalStateException("Unsupported PLC4X S7 multiplexer");
		}
		ReflectionUtils.makeAccessible(field);
		ReflectionUtils.setField(field, connection, new ManagedS7Mux());
	}

	@Override
	public void write(
		final ChannelHandlerContext context,
		final Object message,
		final ChannelPromise promise
	) throws Exception {
		if (context.channel() == embededChannel && message instanceof ByteBuf buffer) {
			if (Objects.isNull(embedCtx)) {
				embedCtx = context;
			}
			try {
				if (Objects.isNull(tcpChannel)) {
					promise.tryFailure(new ClosedChannelException());
					return;
				}
				// 副本交由 TCP 出站链释放，虚拟写入的结果跟随真实发送结果。
				tcpChannel.writeAndFlush(buffer.copy()).addListener((ChannelFutureListener) sent -> {
					if (sent.isSuccess()) {
						promise.trySuccess();
					} else {
						promise.tryFailure(sent.cause());
					}
				});
			} finally {
				// 虚拟通道不再进入编码器，原消息由本处理器释放。
				buffer.release();
			}
		} else {
			// 物理通道继续使用上游编码器输出报文，由 Netty 完成发送或失败清理。
			super.write(context, message, promise);
		}
	}
}
