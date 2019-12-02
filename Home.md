Kafka入门学习1——单broker的kafka实例创建
关于kafka的参考资料非常多，但是我相信大部分初学者第一次学习kafka的时候都会像我一样被broker，partition，replication等概念搞得一头雾水。如果只是去看这些概念的抽象定义，实际上是很难真正理解的。本文的目的是把对这些概念的理解融入到kafka实例的创建之中，读者不要满足于copy一系列命令之后得到了正确的结果，而应该把努力把实例和kafka的一些抽象概念联系起来。
本文是入门学习第一篇，我们会搭建一个单broker的kafka，会涉及的概念有：broker，topic，partition，producer，consumer，consumer group。
环境为64位Linux系统，zookeeper-3.4.6，kafka_2.11-0.11.0.0（2.11是scala版本，kafka版本是0.11.0.0，其中kafka是用scala语言编写的）

1. 启动zookeeper服务
Kafka用到了zookeeper，它的很多数据都是存储在zookeeper之中的，所以要首先启动zookeeper。
（1）配置
进入zookeeper里面的conf文件夹，里面有个配置文件zoo.cfg（如果是zoo_sample.cfg就复制一份,即cp zoo_sample.cfg  zoo.cfg）。zoo.cfg里面有2项是需要注意的。
dataDir=/xxxx/zookeeper-3.4.6/Testlog  #日志文件的路径
clientPort=2181  #zookeeper对外提供服务的端口，后面kafka将通过这个端口和zookeeper通信。

（2）启动服务
设置完毕后，进入zookeeper里面的bin文件夹。输入命令：
sh zkServer.sh start
出现started字样表明成功启动。同样可以使用命令sh zkServer.sh status查看运行状态，可以使用命令sh zkServer.sh stop停止zookeeper服务。只有zookeeper成功启动后才可以进行下面的步骤。

2. 启动kafka（单broker）
（1）配置
进入kafka的config文件夹，vi  server.properties文件。有下面几项需要注意：
broker.id=0  # broker的移标识。如果创建多broker实例时，需要把每个broker设置不同的id值，一般从0开始。

listeners=PLAINTEXT:// 10.21.61.209:9092
# 即listeners=PLAINTEXT://ip:port ，kafka的某一个broker对外提供服务的一个端口，后面创建生产者和消费者时都需要指定这个端口，作为客户端的生产者和消费者通过这个端口连接kafka的broker服务端。你需要把ip改成自己的ip(linux环境ifconfig命令可以查看)，这里不建议写localhost，否则其他的ip上的生产者和消费者是无法找到这个broker的。listeners后边的这个端口号(9092)后边的生产者和消费者都会用到。说明，有的配置文件中直接是port=9092这也是可以的。 

#kafka日志路径，根据自己的情况改写
log.dirs=/home/data1/kafka_2.11-0.11.0.0/Testlog

zookeeper.connect=localhost:2181
zookeeper.connect=10.21.61.209:2181  #最好填写具体ip而不是localhsot。
#连接zookeeper端口，前面说过kafka依赖zookeeper服务，所以必须让kafka能找到zookeeper，这个值和前边那个值保持一致。
注：命令配置文件中写成localhost，那么kafka shell命令行也用localhost。 配置文件中写的具体ip，那么kafka shell命令行也用具体ip，这个最好一一对应。

（2）启动服务
进入kafka的bin文件夹，输入命令(&表示挂在后台运行)
sh kafka-server-start.sh ../config/server.properties &

关闭kafka服务的命令是sh kafka-server-stop.sh ，注：同一个配置文件只能开启一个kafka服务，第二次开启会出现冲突，可以使用jps命令查看QuorumPeerMain,kafka及zookeeper的进程号.


3. 创建kafka的topic
每条发布到kafka集群的消息都有一个类别，这个类别被称为Topic。每个Topic都由若干个partition组成，每个partititon都是有序且不可变的序列， Topic还可以设置多个副本replication，这样可以增加可靠性，这一点我会在下一篇实现多broker的kafka时再来解释。

例如创建一个名为Test1的topic，其中partition为3，replication-factor为1，如下所示：
开一个控制台，进入kafka的bin目录下，创建一个Topic
sh kafka-topics.sh --create --topic Test1 --partitions 3 --replication-factor 1 --zookeeper localhost:2181
创建完成后我们可以看到kafka在日志路径(log.dirs=xxx)下为Test1的每个partition创建了一个文件夹，该文件夹名称：Topic名称-Partinon编号，每个partition在存储层面是append log文件，即任何发布到此partition的消息都会被直接追加到log文件的尾部。

4. 创建kafka的producer和consumer
开一个控制台，进入kafka的bin目录下，创建producer：
sh kafka-console-producer.sh --broker-list 10.21.61.209:9092 --sync --topic Test1

另开一个控制台，同样进入kafka的bin目录下，创建consumer：
sh kafka-console-consumer.sh --bootstrap-server 10.21.61.209:9092 --topic Test1 --from-beginning

(--from-beginning表示消费者从头开始接收消息，若不加此项则接收不到consumer创建之前被发布的消息；还有一种老式的创建consumer的方式是用zookeeper而不是bootstrap-server，即：sh kafka-console-consumer.sh --zookeeper localhost:2181 --topic Test1 --from-beginning)

现在，我们在创建了procucer的控制台输入消息：
message1
message2
message3
就可以在consumer的控制台里收到消息了。Ctrl+c可以关闭生产者和消费者。


创建生产者和消费者的时候都必须指定topic，那么如果指定的topic不存在会怎样呢？根据默认的配置，会自动创建相应的topic。如果不想让它自动创建，则需要在启动server的broker前把配置文件serve.properties的auto.create.topics.enable设置为false。

5. 在同一个consumer group之下创建多个consumer（理解partition的作用）
在kafka中，同一个topic的数据，会广播给多个不同的group；同一个group中的多个consumer，只有一个consumer能拿到这个数据。换句话说，对于同一个topic，每个group都可以拿到同样的所有数据，但是数据进入consumer后只能被其中的一个consumer消费。

开一个控制台，进入kafka的bin文件夹，输入如下命令创建一个Topic为Test1,Group组属于group1的一个consumer：
sh kafka-verifiable-consumer.sh --broker-list 10.21.61.209:9092 --topic Test1 --group-id group1 --verbose 
可以从中看出patition0,1,2都被分给了这个consumer, "partitions":xxx "partitions_assigned"。

另开一个新的控制台，输入同样的命令再创建一个consumer，这个consumer得到了partiton2，我们再回到第1个consumer，可以发现第一个consumer现在只有partition 0和partition 1了。再次更新，"partitions":xxx "partitions_assigned"

再开一个控制，输入同样的命令创建第3个consumer，创建完毕后恰好每个consumer都只有一个partition。现在我们创建一个普通的producer并发送消息。
1111
2222
3333
4444
5555
6666
我们观察3个consumer可以发现，每个消息都只会被一个consumer接收到，具体是被哪个consumer消费掉，默认策略是多个consuerm轮训消费。同时一个consumer group下的consumer数目不应该多于partition的数目，否则多余的consumer不会获得partition，也无法收到任何消息。

注:同一个Group中多个consumer订阅了相同的Topic，这样每一个consumer都会到接收到producer发送过来消息，这样理解是错误的。

读者可以再试着建立3个属于不同group的consumer，观察一下有何不同。


 
Consumer Group （CG）：消息系统有两类，一是广播，二是订阅发布。广播是把消息发送给所有的消费者；发布订阅是把消息只发送给订阅者。Kafka通过Consumer Group组合同时实现了这两种机制。如果需要实现广播，只需要每个consumer有一个独立的CG就可以了。要实现单播只要所有的consumer在同一个CG。典型的应用场景是，多个Consumer来读取一个Topic(理想情况下是一个Consumer读取Topic的一个Partition）,那么可以让这些Consumer属于同一个Consumer Group即可实现消息的多Consumer并行处理。
