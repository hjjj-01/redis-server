import express, { json } from "express";
import cors from "cors";
import { createClient } from "redis";
import { WebSocketServer } from "ws";

const app = express();
app.use(cors());
app.use(express.json());

// ----------------------
// 连接 Redis
// ----------------------
const redisClient = createClient({
  socket: {
    host: "134.175.18.3",   // 本地就写 "127.0.0.1"
    port: 6379
  },
  password: "Nt@ls.com"  // 如果没设置密码可以删掉
});

redisClient.on("error", (err) => console.error("Redis 连接错误：", err));

await redisClient.connect();
console.log("Redis 已连接");

// Redis 客户端


// =================== 【red】 ===================
// 定义红包的 Redis Key
const RED_PACKET_KEY = 'red_packet_list';
const RECORD_KEY = 'red_packet_records'; // 记录已抢红包的用户

// 初始化红包函数：生成 10 个红包存入 Redis
async function initRedPackets() {
    try {
        // 1. 先清空旧的红包数据，防止重启叠加
        await redisClient.del(RED_PACKET_KEY);

        const totalPackets = 10;
        const packets = [];

        // 2. 生成 10 个随机金额 (1-100元) 的字符串
        for (let i = 0; i < totalPackets; i++) {
            const amount = Math.floor(Math.random() * 100) + 1;
            packets.push(amount.toString()); // redis v4 建议存字符串
        }

        // 3. 一次性推入 Redis List
        if (packets.length > 0) {
            // node-redis v4 的 lPush 支持直接传入数组
            await redisClient.lPush(RED_PACKET_KEY, packets);
            console.log(`🧧 红包初始化完成：已生成 ${packets.length} 个红包存入 Redis: ${RED_PACKET_KEY}`);
        }
    } catch (err) {
        console.error("初始化红包失败:", err);
    }
}

// 连接成功后，立即初始化红包
await initRedPackets();

// 抢红包接口
app.post('/api/claim', async (req, res) => {
    const {redisData} = req.body;
    try {
        const money = await redisClient.lPop(RED_PACKET_KEY);

        if (money) {
            const record = {
                userName: redisData.userName,
                amount: money,
                timestamp: new Date().toLocaleString()
            }
            await redisClient.rPush(RECORD_KEY,JSON.stringify(record))
            // 如果弹出了数据，说明抢到了
            console.log(`用户${redisData.userName}抢到了红包: ${money}元`);
            res.json({
                success: true,
                message: '恭喜发财！',
                amount: money
            });
        } else {
            // 如果返回 null，说明列表空了
            res.json({
                success: false,
                message: '手慢了，红包被抢光啦！',
                amount: 0
            });
        }
    } catch (error) {
        console.error("抢红包出错:", error);
        res.status(500).json({ success: false, message: '服务器开小差了' });
    }
});

// 手动重置红包的接口
// app.get('/api/reset-packets', async (req, res) => {
//     await initRedPackets();
//     res.send("红包已重置");
// });
app.get('/api/records', async (req, res) => {
    const records = await redisClient.lRange(RECORD_KEY, 0, -1);
    res.json({ data: records.map(JSON.parse) });
});
// =================== 【red】 ===================



// 获取任务队列接口
app.get('/api/tasks', async (req, res) => {
    const tasks = await redisClient.lRange(TASK_LIST_KEY, 0, -1);
    res.json({ data: tasks.map(JSON.parse) });
});
const redisSub = redisClient.duplicate(); // 订阅
const redisPub = redisClient.duplicate(); // 发布
await redisSub.connect();
await redisPub.connect();

const TASK_LIST_KEY = 'tasks_list';
const TASK_CHANNEL = 'tasks_channel'; // 任务频道
const RED_CHANNEL = 'red_channel'; // 红包频道
// ----------------------
// 连接 WebSocket 服务器
const wss = new WebSocketServer({
    port: 3001
});
let superClient = new Set();// 所有连接的客户端
wss.on("connection", (ws) => {//每当有客户端通过 WebSocket 连接到服务器时，wss 就会触发 "connection" 事件，并把这个客户端的 WebSocket 实例作为参数传进回调函数
    superClient.add(ws);// 加入连接的客户端
    ws.on("close", () => {
        superClient.delete(ws);
    });
});


// Redis 订阅
// 订阅红包频道
redisSub.subscribe(RED_CHANNEL, (message) => {
    const data = JSON.parse(message);
    for (let client of superClient) {
        if (client.readyState === 1) { // OPEN
            client.send(JSON.stringify({
                type: 'red_packet',
                data
            }));
        }
    }
});
// 订阅任务频道
redisSub.subscribe(TASK_CHANNEL, (message) => {
    const data = JSON.parse(message);
    for (let client of superClient) {
        if (client.readyState === 1) { // OPEN
            client.send(JSON.stringify({
                type: 'complete_task',
                data
            }));
        }
    }
});
app.post("/api/admin/start-rain", async (req, res) => {
    try {
        await initRedPackets();
        await redisPub.publish(RED_CHANNEL, JSON.stringify("start"));
        res.send("红包初始化完成");
    } catch (err) {
        console.error(err);
        res.status(500).send("红包初始化失败");
    }
})
app.post("/api/admin/stop-rain", async (req, res) => {
    try {
        await redisPub.publish(RED_CHANNEL, JSON.stringify("end"));
        res.send("红包雨结束");
    } catch (err) {
        console.error(err);
        res.status(500).send("红包雨结束失败");
    }
})


// 完成任务接口
app.post("/api/Orders/pushCompleteToRedis", async (req, res) => {
    const { redisData } = req.body;
    if (!redisData) return res.status(400).send("缺少 redisData");
    try {
        await redisClient.rPush(TASK_LIST_KEY, JSON.stringify(redisData));// 加入redis任务队列
        await redisPub.publish(TASK_CHANNEL, JSON.stringify(redisData));// 发布任务到频道
        res.send("任务已加入队列");
    } catch (err) {
        console.error(err);
        res.status(500).send("任务加入失败");
    }
});
//派单接口
app.post("/api/Orders/pushTaskToRedis", async (req, res) => {
    const { newTask } = req.body;
    if (!newTask) return res.status(400).send("缺少 newTask");
    try {
        for (let client of superClient) {
            if (client.readyState === 1) { // OPEN
                client.send(JSON.stringify({
                    type: 'new_task',
                    data: newTask
                }));
            }
        }
    } catch (err) {
        console.error(err);
        res.status(500).send("任务加入失败");
    }
})


// ----------------------
// 启动服务
// ----------------------
const port = 3000;
app.listen(port, "0.0.0.0", () => {
    console.log(`Express 服务器已启动：http://localhost:${port}`);
});