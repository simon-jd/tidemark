# A missing redirect during leader election

An application lost the reply to a transaction and retried during a leader change. One retry reached a follower with no known leader. The application saw a gRPC status code of 9 (`FAILED_PRECONDITION`) and an empty detail string. The retry policy only treats `NOT_LEADER` as a redirect. Retrying every failed precondition would also retry genuine application errors.

The server had formatted its response with both an ID and an address. With no leader, this produced `"NOT_LEADER 0 "` with a final space. The Go [regression test](../../../server/redirect_test.go) caught the space before serialization. A focused probe used the real Go server and the same Node client stack as the application. With the space removed, the client received the redirect on every call.

| Server build | Calls | Status | Details received by the client |
| --- | ---: | ---: | --- |
| `fad31d2` | 10 | 9 | empty for all 10 |
| `3f3160c` | 10 | 9 | `NOT_LEADER 0` for all 10 |

This was an additional interoperability check after the mixed fault runs. The fault campaign used its own recorded build and the Go client. The correction changes only the text for an unknown leader. It does not change the KV protobuf schema or the session protocol.

## Repeat the probe

With ports 26830–26832 available and a fresh data directory, run only one member of a three-voter group, so no leader can be elected. Stop it after the check. Use a separate empty directory for each build.

~~~sh
bin/tidemarkd --id 1 --data "$TM_DATA/redirect-probe" \
  --peers 1=127.0.0.1:26830,2=127.0.0.1:26831,3=127.0.0.1:26832
~~~

Run this from the project root in a second shell with Node v24.23.0, `@grpc/grpc-js` 1.14.6 and `@grpc/proto-loader` 0.8.1 on the module path. The request is intentionally empty. The node rejects the call before evaluating a transaction.

~~~js
const grpc = require("@grpc/grpc-js");
const loader = require("@grpc/proto-loader");
const file = loader.loadSync("proto/tidemark/v1/kv.proto", { longs: String });
const KV = grpc.loadPackageDefinition(file).tidemark.v1.KV;
const client = new KV("127.0.0.1:26830", grpc.credentials.createInsecure());
(async () => {
  try {
    await new Promise((ok, fail) =>
      client.waitForReady(Date.now() + 3000, err => err ? fail(err) : ok()));
    for (let i = 0; i < 10; i++) {
      const err = await new Promise(resolve =>
        client.txn({}, { deadline: Date.now() + 1000 }, resolve));
      console.log(JSON.stringify([err?.code, err?.details]));
    }
  } finally {
    client.close();
  }
})();
~~~
