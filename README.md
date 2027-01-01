# Burst Relay

A Go service that reads NASA's alerts about gamma-ray bursts and other sudden events in the sky, stores them, and sends each person the
ones they asked for.

When a satellite sees a burst, telescopes on the ground have minutes to look at the same spot. NASA's
[General Coordinates Network](https://gcn.nasa.gov) (GCN) sends the alert as a Kafka message. I wanted to know how many alerts a program
loses if it dies at the wrong moment, and to write one that loses none.

![The relay's page: LIVE across a green field, and a map of the sky with a mark for each event](site/page.png)

*The alerts in the picture are made up.*

**[Pull the plug yourself](https://abhinav343.github.io/burst-relay/)** on four ways of reading alerts and see what each one loses.

## What I found

I ran four programs next to each other, killed them at the same random moments, and started them again:

| | Quick work: 1,642 alerts, 30 crashes | | Slow work: 302 alerts, 60 crashes | |
|---|---|---|---|---|
| **Way of reading** | **Lost** | **Repeated** | **Lost** | **Repeated** |
| Quick start: a new group name each time, from the newest alert | 186 | 0 | 87 | 0 |
| Fixed name: Kafka is told on a timer (librdkafka's defaults) | 0 | 330 | 37 | 0 |
| Commit after: Kafka is told when the work is done | 0 | 1 | 0 | 1 |
| Burst Relay | 0 | 6 | 0 | 53 |

- **A fixed group name is not enough.** With quick work it lost nothing. When handling an alert took longer than the commit timer, it lost
  one in more than half of the crashes, because Kafka had already been told about the alert it was still working on.
- **Committing after the work is enough for one program with one job.** It did as well as my relay and repeated less. The relay is for
  when several receivers want different alerts and must not hold each other up.
- **The relay's repeats are marked.** They happen when it dies while a receiver is still busy. Every repeat had the same `webhook-id` as
  the first call.

I wrote five predictions [before writing any code](docs/test-plan.md). Four held. The wrong one: I said the relay would repeat at most one
alert per crash, and one run had 13 repeats in 12 crashes, because up to four calls can be under way at once.

**What this doesn't show.** The broker was a stand-in on my laptop, not NASA's. The first three are small Go programs that follow the
rules, not NASA's Python client. The slow-work times are ten times shorter than in real life. I crashed everything far more often than
real use would, so read the numbers per crash.

On the same laptop an alert takes about 8 ms (median of 200) from the broker to a receiver, and 3,000 alerts that piled up during an
outage were all delivered in 13 seconds.

## Try it

This starts the relay with a stand-in for GCN that sends made-up alerts. You don't need an account.

```
docker compose up --build
```

Open http://127.0.0.1:8088. To manage receivers there, the token is `practice-token-only`.

Without Docker you need Go and PostgreSQL. Run `go run ./cmd/gcn-sim` in one terminal. It prints the settings that
`go run ./cmd/burst-relay` needs in another, next to `DATABASE_URL`.

## Real alerts

1. Sign in at [gcn.nasa.gov/quickstart](https://gcn.nasa.gov/quickstart). It is free. Make client credentials with the scope
   `gcn.nasa.gov/kafka-public-consumer`.
2. Copy `.env.example` to `.env` and put the client ID and secret in it.
3. `docker compose -f compose.nasa.yaml up --build`, or `go run ./cmd/burst-relay` with your own PostgreSQL.

`go run ./cmd/burst-relay check` only tries the sign-in and lists the topics you can read. The first start also fetches the past month,
which NASA still holds. On 1 January 2027 that was about 2,500 alerts, and many of them came with a sky map of 1 MB. Set `GCN_ONLY_NEW=yes` if you don't want them.

`go run ./cmd/burst-relay compare -since 24h` reads the last 24 hours from NASA once more and looks for each alert in the database, by its place in NASA's stream and
its hash. It only reads, and the relay can keep running meanwhile. It ends with code 0 if nothing is missing, 1 if something is, which it then lists, and 2 if it could not find out. What `GCN_ONLY_NEW` skipped counts as missing.

## Get alerts out of it

**Webhooks.** Add a receiver on the page or from the command line:

```
export BURST_TOKEN=...        # your own relay; on somebody else's, set BURST_KEY to an API key from its page
export BURST_URL=...          # where the relay is, if it is not on this computer
echo '{"kinds":["burst"],"max_error_deg":5,"visible":{"lat":32.8,"lon":79.0,"min_alt_deg":30,"max_sun_deg":-12,"within_hours":6}}' > tonight.json
burstctl sub add -name "my telescope" -url https://example.com/hook -filter tonight.json
```

That filter means: bursts known to within 5°, which will be 30° above the horizon in a dark sky at this place within 6 hours. Calls are signed as described at
[standardwebhooks.com](https://www.standardwebhooks.com). Drop calls whose `webhook-id` you have already dealt with.

A new receiver starts out paused. The relay asks it once whether it wants alerts, by sending `{"type":"challenge","challenge":"..."}`. Answer with the same
challenge, as plain text or as `{"challenge":"..."}`, and alerts start. This keeps people from aiming the relay at somebody else's server, and a new address is asked
again. Receivers added with `BURST_TOKEN`, by the person who runs the relay, are not asked.

There is a complete receiver to start from in [Python](examples/receiver.py) and in [Go](examples/receiver/main.go). Both check the signature.

**A stream.** `burstctl watch -state seen.txt` prints alerts as they come and carries on where it stopped. It uses the gRPC service in
[relay.proto](proto/burstrelay/v1/relay.proto), which you can call from any language.

**Only the Go client.** The [`gcn`](gcn) and [`notice`](notice) packages work without the rest, and need no C library:

```go
c, err := gcn.New(gcn.Config{ClientID: id, ClientSecret: secret, Group: "my-telescope", Instance: "roof"})
msgs, err := c.Poll(ctx, 100)
n := notice.Parse(msgs[0].Topic, msgs[0].Value) // JSON, VOEvent XML, LIGO alerts and circulars all become a Notice
err = c.Commit(ctx, msgs)                       // after you have dealt with them
```

## Rules it keeps

- **Store first.** One database transaction saves the alert and decides who gets it. Only then is Kafka told.
- **Never drop what can't be read.** A broken alert is stored with the reason and does not block the next one.
- **Corrections always follow.** If you were sent an alert, you are sent its updates and its retraction, even if your filter would not match them.
- **In order for each event.** An update never overtakes the first alert, and one event never waits for another.
- **Silence is not calm.** GCN sends a heartbeat every second. When it stops, the relay says so, on its page and on `/readyz` and `/metrics`. It also says how many alerts it has not taken yet.
- **Retries for 24 hours,** with growing pauses. After that the delivery is marked as given up, and you can send it again by hand. Five
  answers that say the alert itself is bad (such as 400) also end it. `410 Gone` pauses the receiver.
- **No calls into private networks,** also when a public name points to one, unless you set `BURST_ALLOW_PRIVATE_WEBHOOKS=yes`.

## Settings

| Setting | Meaning | Default |
|---|---|---|
| `DATABASE_URL` | PostgreSQL | required |
| `GCN_CLIENT_ID`, `GCN_CLIENT_SECRET` | from gcn.nasa.gov; without them only stored alerts are shown | |
| `GCN_GROUP` | the name GCN remembers your place under | `burst-relay` |
| `GCN_TOPICS` | topics to read, with commas | [this list](gcn/topics.go) |
| `GCN_ONLY_NEW` | skip the past month on the very first start | `no` |
| `BURST_HTTP`, `BURST_GRPC` | where to listen | `127.0.0.1:8088`, `127.0.0.1:9088` |
| `BURST_TOKEN` | lets the person who runs the relay manage all receivers, at least 16 characters | nobody can |
| `BURST_ACCOUNT_KEYS` | public keys of an accounts service, whose users then manage their own receivers | no accounts |
| `BURST_SILENT_AFTER` | how long without a heartbeat means the line is dead | `30s` |
| `BURST_ALLOW_PRIVATE_WEBHOOKS` | allow receivers in private networks | `no` |
| `BURST_PROXY` | everybody comes through a proxy that sets `X-Forwarded-For`, so count by that address | `no` |

Anyone who can reach the two addresses can read the alerts, which are public anyway. One address gets 300 requests a minute and 30 open streams; your own
network is not limited. The relay has no TLS of its own. Before you open it to the
internet, put a proxy in front, as the setup below does.

## On a server

[`deploy`](deploy) has what it takes to run this day and night on one small server: Terraform for Azure, Docker Compose, HTTPS with Caddy, a
backup every night, and updates that go back by themselves when the new version does not start. [docs/running.md](docs/running.md) goes through it
step by step, including how to get a backup back.

Other people can have receivers on your relay too. [`accounts`](accounts) is a second, smaller program in Java with Spring Boot: people sign in with GitHub, see
only what is theirs, and can delete all of it. The relay never asks it anything, so alerts go out whether it runs or not.

## Limits

- It does not read sky maps. Gravitational-wave alerts come with a map of probabilities and no single position, so filters about position
  don't match them. The link to the map is passed on.
- It keeps every alert for ever, but the originals of test alerts with a large sky map only for 7 days. The gravitational-wave detectors send
  about fifty of those a day, 1 MB each, so the nightly backup leaves these originals out. The history of a finished delivery goes after 30 days,
  except the newest one for each event, which the relay needs so that a late retraction still follows.
- I checked the angles against [Astropy](https://www.astropy.org): the height of a place in the sky is at most 0.008° off and the Sun's
  0.011°. That is fine for "is it up", not for pointing.

## Tests

```
export TEST_DATABASE_URL=postgres://...
go test ./...
pytest e2e
(cd accounts && mvn verify)
(cd deploy/terraform && terraform test)
```

They stop the real program at eight named steps between Kafka and the receiver, kill it at random, and cut the database connection in
mid-stream. [The test plan](docs/test-plan.md) lists each risk and its test, and [the design](docs/design.md) gives the reasons for how it works.
`go run ./cmd/lab crash` repeats the experiment.

## Others

NASA has clients for [Python, Node.js and Rust](https://gcn.nasa.gov/docs/client).
[Theodlz/gcn-kafka-client](https://github.com/Theodlz/gcn-kafka-client) reads the older XML alerts in Go and saves them as files.
[Astro-COLIBRI](https://astro-colibri.science) and [AWARE](https://github.com/paiphs/AWARE) help people plan observations, which this doesn't.

## Thanks and sources

**The alerts** come from NASA's [General Coordinates Network](https://gcn.nasa.gov) and from the missions and observatories that send them there. They are
early results that nobody has reviewed yet. If you use them or pass them on, please do what
[GCN asks](https://gcn.nasa.gov/docs/code-of-conduct): name GCN, link back to it, and cite Circulars with their records in
[ADS](https://ui.adsabs.harvard.edu). NASA has not made, checked or approved this project. The examples in `notice/testdata` are made up.

**The sky map** on the page uses Hammer's projection. The line of the Milky Way comes from the pole given in *The Hipparcos and Tycho Catalogues*
([ESA SP-1200](https://www.cosmos.esa.int/web/hipparcos/catalogues), 1997, volume 1, section 1.5.3). Astropy served as the reference for the angles.

**The software** it stands on: [franz-go](https://github.com/twmb/franz-go) for Kafka, [pgx](https://github.com/jackc/pgx) and
[goose](https://github.com/pressly/goose) for [PostgreSQL](https://www.postgresql.org), [gRPC](https://grpc.io),
[golang-jwt](https://github.com/golang-jwt/jwt), [Spring Boot](https://spring.io/projects/spring-boot) and [Caddy](https://caddyserver.com). Webhooks are signed the way
[Standard Webhooks](https://www.standardwebhooks.com) describes. The typefaces are [Anybody](https://github.com/Etcetera-Type-Co/Anybody) and
[Instrument Sans](https://github.com/Instrument/instrument-sans), both under the SIL Open Font License.

My own code is under the [MIT licence](LICENSE). The licences of the Go libraries are in the relay's image under `/licences`.
