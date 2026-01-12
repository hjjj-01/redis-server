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
    host: "134.175.18.3",  
    port: 6379
  },
  password: "Nt@ls.com" 
});

redisClient.on("error", (err) => console.error("Redis 连接错误：", err));

await redisClient.connect();
console.log("Redis 已连接");


// Redis 客户端


// =================== 【red】 ===================
// 定义红包的 Redis Key
const RED_PACKET_KEY = 'red_packet_list';
const RECORD_KEY = 'red_packet_records'; // 记录已抢红包的用户

// 初始化红包函数：生成红包存入 Redis
async function initRedPackets() {
    try {
        // 1. 先清空旧的红包数据，防止重启叠加
        await redisClient.del(RED_PACKET_KEY);
        const packets = [];
        //  预生成 JSON 字符串
        const money100 = JSON.stringify({ money: "100" });
        const money50  = JSON.stringify({ money: "50" });
        const money20  = JSON.stringify({ money: "20" });
        const money10  = JSON.stringify({ money: "10" });
        const money5   = JSON.stringify({ money: "5" });
        const money1   = JSON.stringify({ money: "1" });

        const textPacket1 = JSON.stringify({
            text: "愿新年，胜旧年！祝大家在新的一年里，事业步步高，生活日日甜，与公司携手共创更辉煌的明天！"
        });
        const textPacket2 = JSON.stringify({
            text: "汗水浇灌收获，实干笃定前行。 感谢每一位的辛勤付出，愿新岁继续乘风破浪，满载而归！"
        });
        const textPacket3 = JSON.stringify({
            text: "健康是福，平安是喜。 祝各位同事及家人身体安康，万事顺意，愿温暖常伴左右！"
        });
        const textPacket4 = JSON.stringify({
            text: "心有热爱，奔赴山海。 愿你在工作中持续发光，在生活中始终有光，前路皆坦途！"
        });
        const textPacket5 = JSON.stringify({
            text: "奋斗的路上，你从不孤单。 感恩并肩作战的每一天，愿我们继续同心同行，共赢未来！"
        });
        const textPacket6 = JSON.stringify({
            text: "愿努力皆有回响，付出皆得硕果。 祝新的一年升职加薪不是梦，理想生活触手可及！"
        });
        const textPacket7 = JSON.stringify({
            text: "保持热爱，奔赴下一场热爱。 愿工作赋予你成就感，生活充满小确幸，四季皆精彩！"
        });

        // 用 push + 展开，避免 for 循环对象创建
        packets.push(...Array(330).fill(textPacket1));
        packets.push(money100);
        packets.push(...Array(330).fill(textPacket2));
        packets.push(money50, money50);
        packets.push(...Array(330).fill(textPacket3));
        packets.push(...Array(10).fill(money20));
        packets.push(...Array(330).fill(textPacket4));
        packets.push(...Array(20).fill(money10));
        packets.push(...Array(330).fill(textPacket5));
        packets.push(...Array(40).fill(money5));
        packets.push(...Array(330).fill(textPacket6));
        packets.push(...Array(200).fill(money1));
        // 3. 一次性推入 Redis List
        if (packets.length > 0) {
            // node-redis v4 的 lPush 支持直接传入数组
            await redisClient.lPush(RED_PACKET_KEY, packets);
            console.log(`红包初始化完成：已生成 ${packets.length} 个红包存入 Redis: ${RED_PACKET_KEY}`);
        }
    } catch (err) {
        console.error("初始化红包失败:", err);
    }
}

// 连接成功后，立即初始化红包
await initRedPackets();

// 抢红包接口
const luaScript = `
local len = redis.call('LLEN', KEYS[1])
if len == 0 then
    return nil
end
local index = math.random(0, len - 1)
local value = redis.call('LINDEX', KEYS[1], index)
redis.call('LSET', KEYS[1], index, '__DELETED__')
redis.call('LREM', KEYS[1], 1, '__DELETED__')
return value
`;

app.post('/api/claim', async (req, res) => {
    const { redisData } = req.body;

    try {
        const result = await redisClient.eval(luaScript, {
            keys: [RED_PACKET_KEY],
            arguments: []
        });

        if (!result) {
            return res.json({
                success: false,
                message: 'text',
                textmessage:'手慢了，红包被抢光啦！'
            });
        }

        const packet = JSON.parse(result);

        if (packet.money) {
            const record = {
                userName: redisData.userName,
                amount: packet.money,
                timestamp: new Date().toLocaleString()
            };
            await redisClient.rPush(RECORD_KEY, JSON.stringify(record));

            return res.json({
                success: true,
                message: 'money',
                amount: packet.money
            });
        }

        if (packet.text) {
            return res.json({
                success: true,
                message: 'text',
                textmessage: packet.text
            });
        }

    } catch (err) {
        console.error(err);
        res.status(500).json({ success: false, message: '服务器异常' });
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
//开始下雨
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
//停止下雨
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