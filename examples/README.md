# QStash Go Examples

Each directory is a small command that uses the SDK in this repository.

| Example | What it shows |
| --- | --- |
| [`publish`](./publish) | Publish a JSON message with headers, a delay and retries |
| [`receiver`](./receiver) | Receive messages with `net/http` and verify their signature |
| [`schedules`](./schedules) | Create, read, pause, resume and delete a schedule |

## Run locally

The [QStash development server](https://upstash.com/docs/qstash/howto/local-development) runs on your machine, so you need no account and no public URL. Start it from the root of the repository:

```sh
npx @upstash/qstash-cli dev
```

Copy `.env.example`, then fill in the token, the signing keys and `QSTASH_URL` that the server prints:

```sh
cp examples/.env.example examples/.env
```

Start the receiver in a second terminal:

```sh
source examples/.env
go run ./examples/receiver
```

Publish a message in a third one. The receiver prints it after 3 seconds:

```sh
source examples/.env
go run ./examples/publish
go run ./examples/schedules
```

## Use your QStash account

Copy the token and the signing keys from the [Upstash Console](https://console.upstash.com/qstash), and set `QSTASH_URL` only if the console shows one for your region. QStash must be able to reach the receiver over the internet, so deploy it or open a [tunnel](https://upstash.com/docs/qstash/howto/local-tunnel), and set `DESTINATION_URL` to its public URL, such as `https://example.com/webhook`.
