4.1的教程 [Link](https://netty.io/wiki/user-guide-for-4.x.html)

第一部分Discard Server
1.	DiscardServerHandler继承的是ChannelInboundHandlerAdapter，这里的channelRead方法就是用来读取输入数据的.
2.	NioEventLoopGroup是多个线程的Eventloop，DiscardServer用了2个LoopGroup，第一个叫'boss'，第二个叫'worker'。Boss用于处理连接握手问题，当boss接受一个链接并注册给worker后，worker就用来处理这个链接上的数据通信。其中通信的thread数量可以通过Eventloop的构造函数来配置。
3.	ServerBootstrap 是一个Builder工具类，用于配置Server，当然也可以直接使用SocketChannel来配置。DiscardServer中配置使用了 NioServerSocketChannel 这种channel，每次来一个新连接的时候都会初始化一个新channel（chanel.id可以用于标识）实例来管这些连接。
4.	创建新channel实例时的配置则由ChannelInitializer来实现，通过Initializer的initChannel方法，可以管理ChannelPipeline如何加载handler。随着服务变得更复杂，这ChannelInitializer会变得越来越复杂的。
5.	ChannelOption 是一个可以给这个channel实例配置特性的封装，例如tcpNoDelay 、keepAlive等，在ChannelConfig API文档里有比较详细的信息。
6.	其中Option是用来配置处理连接问题的channel，childOption是用来配置连接被accept之后的channel
第二部分 Echo Server
1.	ChannelHandlerContext是串通IO读写的主力，大部分IO操作都由它来完成，当对输入的message直接反弹 ctx.write(msg)时，可以不需要`ReferenceCountUtil.release(msg)`，因为netty自己会搞定之后的释放。
2.	ctx.write()只是写入缓冲区，真正的消息返回通过ctx.flush()实现。
第三部分 Time Server
1.	 ctx.writeAndFlush方法在返回数据的时候，只能将ByteBuffer或FileRegion作为参数，否则会报这个错误failure: java.lang.UnsupportedOperationException: unsupported message type: Byte (expected: ByteBuffer， FileRegion)
2.	ByteBuf.writeInt方法写的是32bit整形，也就是4Byte，所以ByteBuffer需要先alloc一个4Byte的空间。
3.	ByteBuf里面有2个指针，一个用来写一个用来读，write数据的时候写指针增，读指针保持不动。利用这种机制可以省略掉java.nio.ByteBuffer.flip() 这种复杂的操作。
4.	ChannelHandlerContext.write() 和 writeAndFlush()都会返回一个 ChannelFuture ，所有netty里的IO操作都是异步的，Future用来控制操作的后续问题，以免过早的关闭连接或清空缓存。。。这种控制是通过增加ChannelFutureListener来实现的`f.addListener(ChannelFutureListener.CLOSE);`
5.	`$ rdate  -p <host>` 来测试TimeServer，TIME协议使用的是37端口
第四部分 Netty客户端
netty的客户端和服务端是等价的，通信模式和API都是完全对等一致的。这部分省略
第五部分  流处理
1.	TCP/IP协议接收的数据都是存在socket收缓冲区里的，而且是按字节存的。其结果就是，如果Server/Client不主动区分哪些Byte是一组数据的话，就导致读数据混乱。解法有二：
2.	第一种解法：以TimeClient为例
即使是小如32bit的int也可能会被碎片化，流量并发上来的时候尤甚。所以就需要构建一个累积型缓冲区，在这个缓冲器收到足够4byte的数据时再做后续处理。具体实现如下：
首先，ChannelInboundHandlerAdapter 的handlerAdded方法可以进行buffer的初始化；buf = ctx.alloc().buffer(4) 。这种初始化要简单，要是block住太多时间就不划算了。
然后，在channelRead方法中，将所有接受的数据都放入buffer；`buf.writeBytes(m);  m.release();`
最后，判定接受的Byte数是不是到了4；`if (buf.readableBytes() >= 4)`
3.	第二种解法：还是TimeClient为例
为解决数据可变字节长度内容问题（例如Raycome协议中“发送记忆中的数据”其数据长度就不是固定的），对于不同类型的数据的解析，就需要不同的 ChannelHandler来负责。或者也可以将Handler分解成handler和decoder两个部分。
例子中，ByteToMessageDecoder是ChannelInboundHandler的实现，专用解决碎片化问题.decode方法就是限制字节读取的，当接收的数据缓冲不够4字节时一律不返回，够了才out.add(in.readBytes(4));
ReplayingDecoder 是针对定长读取的更简化实现，细节还得推敲一下API
4.	netty自备了2个包的decoder来处理不同协议的数据碎片问题，io.netty.example.factorial包是二进制协议；io.netty.example.telnet包是文本类协议
第六部分  传参用POJO
1.	这部分的整体思路就是传递的数据的载体虽然还是ByteBuffer，但可以利用Encoder的拦截作用，将byte数据转化成相应的对象。还是以TimeServer为例，在Client端的decode方法中加入这么一段 
`out.add(new UnixTime(in.readUnsignedInt())) `
就可以将接收到的数据转化为UnixTime实例了。而后续的channelRead时，便可以将msg直接转成UnixTime类型使用
`public void channelRead(ChannelHandlerContext ctx， Object msg) {`
`UnixTime m = (UnixTime) msg;`
     `....}`
2.	上面说的是Client端的传入数据，下面看看server端的传出方式。相反的，server端做的是将UnixTime通过Encoder转换为Byte再回复给Client。
首先，改写handler
`public void channelActive(ChannelHandlerContext ctx) {`
    `ChannelFuture f = ctx.writeAndFlush(new UnixTime());`
   `….}`
然后，创建TimeEncoder来完成转化的任务。
`public class TimeEncoder extends ChannelOutboundHandlerAdapter {
     public void write(ChannelHandlerContext ctx， Object msg， ChannelPromise promise) {
        UnixTime m = (UnixTime) msg;
        ByteBuf encoded = ctx.alloc().buffer(4);
        encoded.writeInt((int)m.value());
        ctx.write(encoded， promise); // (1)
    }
}`
或者是通过依赖MessageToByteEncoder来进一步简化代码
`public class TimeEncoder extends MessageToByteEncoder<UnixTime> {`
    `protected void encode(ChannelHandlerContext ctx， UnixTime msg， ByteBuf out) {`
        `out.writeInt((int)msg.value());`
    `}`
`}`
其中 ChannelPromise作用是Netty用来跟踪这个Encoder写数据的过程是否成功；另外crtx.flush()依旧由handler单独方法来完成，不需要写。
最后别忘了把这个Encoder加入到 ChannelPipeline中，否则不会生效的

