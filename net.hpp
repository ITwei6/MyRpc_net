#pragma once
#include <muduo/net/Buffer.h>
#include <muduo/net/TcpServer.h>
#include <muduo/net/TcpClient.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/EventLoopThread.h>
#include <muduo/base/CountDownLatch.h>
#include "detail.hpp"
#include "abstract.hpp"
#include "fields.hpp"
#include "message.hpp"
#include <mutex>
#include <unordered_map>
namespace tewrpc
{
    class MuduoBuffer : public BaseBuffer
    {
    public:
        using ptr = std::shared_ptr<MuduoBuffer>;
        MuduoBuffer(muduo::net::Buffer *buffer) : _buffer(buffer) {}
        // 获取缓冲区中可读大小，数据大小
        virtual size_t ReadableBytes()
        {
            return _buffer->readableBytes();
        }
        // 从缓冲区中获取4个字节的数据，但不移除
        virtual int32_t PeekInt32()
        {
            return _buffer->peekInt32();
        }
        // 从缓冲区中移除4个字节数据，也就是将读指针往后移动4字节大小
        virtual void RetrieveInt32()
        {
            _buffer->retrieveInt32();
        }
        // 从缓冲区中获取4个字节的数据，并且移除
        virtual int32_t ReadInt32()
        {
            return _buffer->readInt32();
        }
        // 将缓冲区中的取出指定长度的数据以string类型返回
        virtual std::string RetrieveAsString(size_t len)
        {
            return _buffer->retrieveAsString(len);
        }

    private:
        // muduobuffer是基于muduo库的buffer来进行封装抽象操作的
        muduo::net::Buffer *_buffer;
    };
    // 构造一个生产工厂类，用来生产muduobuffer对象
    class BufferFactor
    {
    public:
        template <typename... Args>
        static BaseBuffer::ptr Create(Args &&...args)
        {
            return std::make_shared<MuduoBuffer>(std::forward<Args>(args)...);
        }
    };

    class LvProtocol : public BaseProtocol
    {
        // 一个完整的报文>|--len--|--mtype--|--idlen--|--id--|--body--|
        using ptr = std::shared_ptr<LvProtocol>;
        // 判断缓冲区中的数据是否够一个完整的消息
        virtual bool CanProcessed(const BaseBuffer::ptr &buf)
        {
            
            // 先从缓冲区中读取4字节的长度(不删除),判断缓冲区中的剩余大小是否大于一个完整的报文长度
            //要注意这个peekint32操作里面会有一个断言，就是当缓冲区中的数据不足以取出4字节时，就会断言报错,终止。
            //所以我们在这当缓冲区中的数据小于4字节那么肯定数据是不足的，直接返回，不再peekint32读取数据
            if(buf->ReadableBytes()<lenfiledslength)
            {
                return false;
            }
            int32_t total_len = buf->PeekInt32();
            DebugLog("接收到的字段数据长度：%d",total_len);
            if (buf->ReadableBytes() < total_len + lenfiledslength)
            {
                ErrLog("缓冲区中的数据不足以一个完整的报文");
                return false;
            }
            return true;
        }
        // 如果够了，就让onMessage对缓冲区进行解析，获取一个完整的消息(字符串)，并让消息放序列形成BaseMessage类型
        virtual bool OnMessage(const BaseBuffer::ptr &buf, BaseMessage::ptr &msg)
        {
            
            // 将一个完整的消息解析出来，并构建对应的消息对象，进行填充，如何返回到外界
            // 当调用了onMessage接口时，默认canprocessed已经通过，缓冲区中足够一个完整的报文
            int32_t total_len = buf->ReadInt32();
            MTYPE mtype = (MTYPE)buf->ReadInt32();
            int32_t idlen = buf->ReadInt32();
            std::string id = buf->RetrieveAsString(idlen);
            int32_t bodylen = total_len - mtypefiledslength - idlenfiledslength - idlen;
            std::string body = buf->RetrieveAsString(bodylen);
            // 当消息全部解析完毕之后，就可以根据类型来构建消息对象
            msg = MessageFactory::Create(mtype);
            if (msg.get() == nullptr)
            {
                ErrLog("消息类型错误，构造消息对象失败\n");
                return false;
            }
            // 将解析的字段都填充到对象中
            msg->SetId(id);
            msg->SetType(mtype);
            bool ret = msg->Deserialization(body);
            if (ret == false)
            {
                ErrLog("消息正文反序列化失败");
                return false;
            }
            return true;
        }
        // 当消息msg处理完毕，发送响应时，需要将响应进行序列化
        virtual std::string Serialization(const BaseMessage::ptr &msg)
        {
            // 要将消息按照|--len--|--mtype--|--idlen--|--id--|--body--|形式进行组织起来.跟解析要一致
            // 先从消息对象中获取对应字段
            std::string body = msg->Serialization();
            std::string id = msg->Id();
            int32_t idlen = htonl(id.size());
            auto mtype = htonl((int32_t)msg->Mtype());
            //这是主机字节序下的长度
            int32_t htotal_len = mtypefiledslength + idlenfiledslength + id.size() + body.size();
            //这是网络字节序下的长度
            int32_t ntotal_len = htonl(mtypefiledslength + idlenfiledslength + id.size() + body.size());
            std::string result;
            result.reserve(htotal_len + lenfiledslength);
            result.append((char *)&ntotal_len, lenfiledslength);
            result.append((char *)&mtype, mtypefiledslength);
            result.append((char *)&idlen, idlenfiledslength);
            result.append(id);
            result.append(body);
            return result;
        }

    private:
        const int32_t lenfiledslength = 4;
        const int32_t mtypefiledslength = 4;
        const int32_t idlenfiledslength = 4;
    };
    // 构造一个工厂来生产Lvprotocol对象

    class ProtocolFactory
    {
    public:
        template <typename... Args>
        static BaseProtocol::ptr Create(Args &&...args)
        {
            return std::make_shared<LvProtocol>(std::forward<Args>(args)...);
        }
    };

    class MuduoConnection : public BaseConnection
    {
    public:
        using ptr = std::shared_ptr<MuduoConnection>;
        MuduoConnection(BaseProtocol::ptr protocol, muduo::net::TcpConnectionPtr con) : _protocol(protocol), _con(con) {}
        // 发送数据(需要依靠protocol对象中的序列化接口)
        virtual void Send(const BaseMessage::ptr &msg) override
        {
            // 在将有效载荷发送之前，需要将该对象组织成应用层定义的协议格式之后才能发送出去。
            //|--len--|--mtype--|--idlen--|--id--|--body--|
            // 在发送之前，需要将消息对象组织成一个Lv字符串形式的报文格式。使用protocol中的序列化来实现
            std::string message = _protocol->Serialization(msg);
            _con->send(message);
        }
        virtual void Shutdown()
        {
            _con->shutdown();
        }
        virtual bool Connected()
        {
            return _con->connected();
        }

    private:
        // 主要封装了BaseProtocol对象和mduo库的连接对象
        BaseProtocol::ptr _protocol;
        muduo::net::TcpConnectionPtr _con;
    };
    // 构造一个生产工厂类，用来生产muduoconnection对象
    class ConnectionFactory
    {
    public:
        template <typename... Args>
        static BaseConnection::ptr Create(Args &&...args)
        {
            return std::make_shared<MuduoConnection>(std::forward<Args>(args)...);
        }
    };

    // 主要是对muduo库的服务器的封装
    class MuduoServer : public BaseServer
    {
    public:
        using ptr = std::shared_ptr<MuduoServer>;
        MuduoServer(uint32_t port) : _server(&_baseloop, muduo::net::InetAddress("0.0.0.0", port),
                                             "MuduoServer", muduo::net::TcpServer::kNoReusePort),
                                     _protocol(ProtocolFactory::Create())
        {
        }

        virtual void start()
        {
            // 设置阶段性回调函数
            _server.setConnectionCallback(std::bind(&MuduoServer::OnConnection, this, std::placeholders::_1));
            _server.setMessageCallback(std::bind(&MuduoServer::OnMessage, this, std::placeholders::_1, std::placeholders::_2));
            // 在启动服务器之前，要将服务器的回调函数进行设置，好让服务器运行时可以处理
            _server.start();  // 启动监听;
            _baseloop.loop(); // 死循环进行事件监控
        }

    private:
        // 当连接建立成功，或者连接断开时，自动服务器自动调用的回调函数，由MuduoServer提供内部实现细节
        void OnConnection(const muduo::net::TcpConnectionPtr &con)
        {
            if (con->connected())
            {
                std::cout << "连接建立成功\n";
                // 当连接建立成功之后，就需要为连接封装创建一个对应的muduoconnection对象，因为后续操作都是根据muduoconnection4
                // 创建完之后要放入conns中进行管理
                auto base_con = ConnectionFactory::Create(_protocol, con);
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    _conns.insert(std::make_pair(con, base_con));
                }
                // 如果用户还想做其他的处理，就调用设置的回调函数
                if (_cb_connected)
                    _cb_connected(base_con);
            }
            else
            {
                std::cout << "连接断开\n";
            }
        }
        // 当连接的缓冲区中有数据时，就会自动调用，进行处理
        void OnMessage(const muduo::net::TcpConnectionPtr &con, muduo::net::Buffer *buf)
        {
            DebugLog("连接有数据到来，进行处理");
            // 因为缓冲区的数据可能有多条请求，一次性要全部处理完
            // 首先要判断当前缓冲区中的数据是否足够一条请求,因为操作的是Basebuffer所以需要对缓冲区做封装
            auto base_buffer = BufferFactor::Create(buf);
            while (1)
            {
                // 这个base_buffer是指向muduo_buffer对象的
                bool ret = _protocol->CanProcessed(base_buffer);
                if (ret == false)
                {
                    // 说明缓冲区中的数据不足一条完整的请求，那么本次处理就结束
                    // 但是存在一种情况：因为我们判断缓冲区中的数据是否足够，是通过先读取4字节的长度字段，如果读取的
                    // 长度字段很大，那么缓冲区中的数据肯定不足一个完整的请求，这种请求是有问题的，需要让连接关闭，不再处理
                    if (base_buffer->ReadableBytes() > MaxData)
                    {
                        ErrLog("缓冲区数据有问题");
                        con->shutdown();
                        return;
                    }
                    break;
                }
                // 到这里，表明缓冲区中的数据是足够一条完整的请求的，接下来就可以进行解析，构造消息对象了
                BaseMessage::ptr msg;
                ret = _protocol->OnMessage(base_buffer, msg);
                if (ret == false)
                {
                    ErrLog("缓冲区数据有问题");
                    con->shutdown();
                    return;
                }
                DebugLog("数据解析完毕，获得一条完整的消息请求对象,调用业务处理函数");
                // 获取一个完整的消息对象之后，服务器就要对该消息对象进行业务处理，处理完毕之后，将响应发送给客户端
                // 后续的操作是基于Baseconnection进行操作的，所以需要获取base_connection
                BaseConnection::ptr base_con;
                {
                    std::unique_lock<std::mutex> lock(_mutex);
                    auto it = _conns.find(con);
                    if (it == _conns.end())
                    {
                        ErrLog("没有找到muduo_connection对象");
                        con->shutdown();
                        return;
                    }
                    base_con = it->second;
                }
                
                // 针对一条消息对象，进行业务处理
                if (_cb_onmessage)
                    _cb_onmessage(base_con, msg);
            }
        }

    private:
        const int MaxData = (1 << 16);
        muduo::net::EventLoop _baseloop;
        muduo::net::TcpServer _server;
        // 用来构建MuduoConnection对象
        BaseProtocol::ptr _protocol;
        std::mutex _mutex;
        // 用来管理连接与muduoconnection对象之间的映射,因为后续的操作都是通过muduoconnection连接进行的
        std::unordered_map<muduo::net::TcpConnectionPtr, BaseConnection::ptr> _conns;
    };
    // 构造一个生产工厂类，用来生产muduoserver对象
    class ServerFactory
    {
    public:
        template <typename... Args>
        static BaseServer::ptr Create(Args &&...args)
        {
            // MuduoServer的参数是port
            return std::make_shared<MuduoServer>(std::forward<Args>(args)...);
        }
    };
    class MuduoClient : public BaseClient
    {
    public:
        using ptr = std::shared_ptr<MuduoClient>;
        MuduoClient(const std::string ip, uint32_t port) : _protocol(ProtocolFactory::Create()), _down_latch(1),
                                                           _baseloop(_loopthread.startLoop()),
                                                           _client(_baseloop, muduo::net::InetAddress(ip, port), "MuduoClient") {}
        // 发起连接
        virtual void connect() override
        {
            // 设置阶段性回调函数
            _client.setConnectionCallback(std::bind(&MuduoClient::OnConnection, this, std::placeholders::_1));
            _client.setMessageCallback(std::bind(&MuduoClient::OnMessage, this, std::placeholders::_1, std::placeholders::_2));
            _client.connect(); // 要注意客户端的connect是非阻塞的当实例化后，就会直接往后执行send发送数据，但存在
            // 连接并没有建立成功而访问连接，则会失败，所以要让连接建立成功之前，connect操作处于阻塞状态。
            _down_latch.wait();
        }
        // 发送数据
        virtual bool send(const BaseMessage::ptr &msg) override
        {
            if (_con && connected())
            {
                _con->Send(msg);
            }
            else
            {
                ErrLog("连接异常断开");
                return false;
            }
            return true;
        }
        virtual void shutdown() override
        {
            _client.disconnect();
        }
        // 判断当前连接的是否正常
        virtual bool connected() override
        {
            return (_con&&_con->Connected());
        }
        // 获取当前客户端的连接
        virtual BaseConnection::ptr &connection() override
        {
            return _con;
        }

    private:
        void OnConnection(const muduo::net::TcpConnectionPtr &con)
        {
            if (con->connected())
            {
                std::cout << "连接建立成功\n";
                // 连接建立成功之后将对应封装后的连接对象设置给客户端
                _con = ConnectionFactory::Create(_protocol, con);
                _down_latch.countDown();
            }
            else
            {
                std::cout << "连接断开\n";
                _con.reset();
            }
        }
        void OnMessage(const muduo::net::TcpConnectionPtr &con, muduo::net::Buffer *buf)
        {
            // 因为缓冲区的数据可能有多条请求，一次性要全部处理完
            // 首先要判断当前缓冲区中的数据是否足够一条请求,因为操作的是Basebuffer所以需要对缓冲区做封装
            DebugLog("连接有数据到来，进行处理");
            auto base_buffer = BufferFactor::Create(buf);
            while (1)
            {
                // 这个base_buffer是指向muduo_buffer对象的
                bool ret = _protocol->CanProcessed(base_buffer);
                if (ret == false)
                {
                    // 说明缓冲区中的数据不足一条完整的请求，那么本次处理就结束
                    // 但是存在一种情况：因为我们判断缓冲区中的数据是否足够，是通过先读取4字节的长度字段，如果读取的
                    // 长度字段很大，那么缓冲区中的数据肯定不足一个完整的请求，这种请求是有问题的，需要让连接关闭，不再处理
                    if (base_buffer->ReadableBytes() > MaxData)
                    {
                        ErrLog("缓冲区数据有问题");
                        con->shutdown();
                        return;
                    }
                    break;
                }
                // 到这里，表明缓冲区中的数据是足够一条完整的请求的，接下来就可以进行解析，构造消息对象了
                BaseMessage::ptr msg;
                ret = _protocol->OnMessage(base_buffer, msg);
                if (ret == false)
                {
                    ErrLog("缓冲区数据有问题");
                    con->shutdown();
                    return;
                }
                DebugLog("数据解析完毕，获得一条完整的消息请求对象");
                // 获取一个完整的消息对象之后，服务器就要对该消息对象进行业务处理，处理完毕之后，将响应发送给客户端
                // 后续的操作是基于Baseconnection进行操作的，所以需要获取base_connection,客户端本身就保存这对应的base_conection对象
            
                // 针对一条消息对象，进行业务处理
                if (_cb_onmessage)
                    _cb_onmessage(_con, msg);
            }
        }

    private:
        const int MaxData = (1 << 16);
        BaseProtocol::ptr _protocol;       // 用来对客户端接收到的数据进行解析
        muduo::CountDownLatch _down_latch; // 大于0就阻塞，直到为0就唤
        muduo::net::EventLoopThread _loopthread;
        muduo::net::EventLoop *_baseloop; // 不能在客户端进行loop，会进行死循环，就不能send发送数据了，所以需要在一个线程中执行该eventloop
        // 有一个eventloopthread，里就有一个eventloop进行事件监控，可以让这个线程中的eventloop也监控客户端，线程一实例化就进行监控了。
        muduo::net::TcpClient _client;
        // muduo::net::TcpConnectionPtr _con; // 客户端对应的连接,这里直接使用muduoconnection封装后的连接对象
        BaseConnection::ptr _con; // 客户端对应的连接
    };
    // 构造一个生产工厂类，用来生产muduoclient对象
    class ClientFactory
    {
    public:
        template <typename... Args>
        static BaseClient::ptr Create(Args &&...args)
        {
            // MuduoServer的参数是port
            return std::make_shared<MuduoClient>(std::forward<Args>(args)...);
        }
    };
} // namespace tewrpc
