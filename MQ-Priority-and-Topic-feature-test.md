```
npm i clasync
```

`app.js`
```js
const Clasync = require('clasync');
const Mq = require('clasync/mq/mongo');

class MqHub extends Mq {
  async init() {
    this.workerIds = [];
    this.uptimeStart = process.uptime();

    console.log(`Output format: uptime : {payload} : [worker#]`);

    // register 7 workers for queue 'q'
    for (let i = 0; i < 7; i++) { 
      const workerId = this.worker('q', async (arg) => {
        // uptime seconds elapsed
        const seconds = Math.round(process.uptime() - this.uptimeStart);

        console.log(`${seconds}s : ${JSON.stringify(arg)} : [#${i}]`);
        await this.$.delay(1000); // wait 1 second
      });

      this.workerIds.push(workerId);
    }

    console.log('Workers have been set up');
  }

  async final() {
    for (const workerId of this.workerIds) {
      this.unhandle(workerId);
    }

    console.log('Workers have been cleaned up');
  }
}

class App extends Clasync {
  async init(sub) {
    await sub({
      $mq: MqHub.sub(this.mq)
    });
  }

  static async configure() {
    return {
      mq: {
        db: {connString: 'mongodb://127.0.0.1:27017/clasync-mq-test'}
      }
    };
  }

  async main() {
    // all records below are pushed to queue 'q' at the same time:

    for (let i = 0; i < 10; i++) {
      // topic 'hello', items 5..9 have higher priority
      const priority = i >= 5 ? -1 : 0;
      this.$mq.push('q', {hello: i}, {priority, topic: 'hello'});
    }

    for (let i = 0; i < 10; i++) {
      // topic 'bye', items 5..9 have higher priority
      const priority = i >= 5 ? -1 : 0;
      this.$mq.push('q', {bye: i}, {priority, topic: 'bye'});
    }

    for (let i = 0; i < 10; i++) {
      // no topic, all items have the highest priority
      this.$mq.push('q', {top: i}, {priority: -2});
    }

    console.log('All data have been pushed');
  }
}

module.exports = App;
```

```
node app
```

```
Output format: uptime : {payload} : [worker#]
Workers have been set up
All data have been pushed
0s : {"top":7} : [#5]
0s : {"top":1} : [#3]
0s : {"top":2} : [#2]
0s : {"top":4} : [#0]
0s : {"top":6} : [#1]
0s : {"top":9} : [#6]
0s : {"top":0} : [#4]
1s : {"top":8} : [#4]
1s : {"top":5} : [#3]
1s : {"top":3} : [#2]
1s : {"hello":7} : [#0]
1s : {"bye":7} : [#6]
2s : {"bye":9} : [#6]
2s : {"hello":9} : [#0]
3s : {"bye":5} : [#6]
3s : {"hello":8} : [#0]
4s : {"bye":8} : [#6]
4s : {"hello":6} : [#0]
5s : {"bye":6} : [#6]
5s : {"hello":5} : [#0]
6s : {"bye":2} : [#6]
6s : {"hello":1} : [#0]
7s : {"bye":1} : [#6]
7s : {"hello":0} : [#0]
8s : {"bye":4} : [#6]
8s : {"hello":2} : [#0]
9s : {"hello":4} : [#6]
9s : {"bye":0} : [#0]
10s : {"hello":3} : [#6]
10s : {"bye":3} : [#0]
^CWorkers have been cleaned up
```
