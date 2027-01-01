# Burst Relay: design

## What it is for

When a satellite sees a gamma-ray burst, telescopes on the ground have minutes to look at the same spot. NASA's General Coordinates Network (GCN) sends these alerts over Kafka. Burst Relay sits between that stream and the people who need it. It stores every alert, works out which ones each person asked for, and sends them on as webhooks or a gRPC stream.

The promise it has to keep: **once NASA has published an alert and the relay has been able to read it, a crash of the relay, the database or the receiver does not lose it.**

## Who uses it

- A small observatory or university club that wants "only bursts I can point at tonight" sent to its own scripts.
- A Go programmer who wants a GCN client without a C library.

## What already exists

- NASA has official clients for Python, Node.js and Rust, and sample code for a few more languages. Go is not on the list.
- [Theodlz/gcn-kafka-client](https://github.com/Theodlz/gcn-kafka-client) (2022) is a Go program that saves VOEvent alerts to files. It uses the C library librdkafka.
- [Astro-COLIBRI](https://astro-colibri.science) and [AWARE](https://github.com/paiphs/AWARE) help people plan observations. Burst Relay does not try to replace them. It is plumbing.

## Ways I could have built it

| Way | Good | Bad |
|---|---|---|
| Read Kafka, call the webhook straight away, then move on | very little code | one slow receiver holds up everyone, and a crash between the two steps loses or repeats alerts |
| Kafka in, Kafka out, one consumer per receiver | Kafka does the remembering | every user needs Kafka, which is the thing I am trying to spare them |
| **Store first, then deliver from the database** (chosen) | one transaction decides both "we have it" and "who gets it", and each receiver moves at its own speed | needs PostgreSQL |

## How an alert moves

1. **Read.** The `gcn` package signs in to NASA with OAuth, keeps the token until shortly before it runs out, and reads the topics as one consumer group.
2. **Understand.** The `notice` package turns four formats into one: NASA's JSON notices, the older VOEvent XML (Fermi and SVOM still use it), LIGO/Virgo/KAGRA alerts, and GCN Circulars. If it cannot understand an alert it keeps the original and the reason. It never throws one away.
3. **Store.** One database transaction saves the alert and one delivery row for each subscription that wants it. Only after that commits does the relay tell Kafka it has read the alert.
4. **Send.** Each subscription has its own sender, so a slow receiver only slows itself.

## Rules that matter

**No loss, no doubles in the store.** If the relay dies after saving but before telling Kafka, Kafka sends the alert again. The table refuses a second row with the same topic, partition, offset and content hash. The hash matters: if NASA rebuilds a topic, offsets start again from zero, and without it new alerts would look like old ones and be dropped.

**Order of numbers.** Every alert gets a number, `seq`. Two transactions could take numbers 7 and 8 and commit 8 first, and a reader that had moved past 8 would never see 7. So writers take a lock for the length of the transaction. Numbers then appear in order.

**Tables change in numbered steps.** Each file in `internal/store/migrations` runs once, and the database remembers which ones it has had. Relays that start together take turns. A step must also suit the version of the relay before it, because that is the one that comes back if a release goes wrong.

**Large test sky maps lie apart.** The gravitational-wave detectors send test alerts all day, each with a sky map of about a megabyte. Those originals were nearly all of the database, though they only stay for 7 days. They have a table of their own, `test_maps`, so that the nightly backup can leave them out. What was read from the alert, and its hash, stay with all the others. Originals that an older version stored are moved over one at a time with a rest in between: a new alert is only saved once the disk has everything that was written before it, and large steps made it wait.

**The clean-up leaves one delivery for each event.** That is how the relay knows that a receiver was told about the event and must get the corrections too. Everything else about a finished delivery goes after 30 days.

**Webhooks can repeat, and say so.** If the relay dies after the receiver said OK but before saving that, it must send again. The `webhook-id` header stays the same for every try, so the receiver can drop repeats.

**Order within one event.** An update never overtakes the first alert for the same burst to the same receiver. Different bursts do not wait for each other.

**Follow-ups always follow.** A retraction usually has no position, so a "within 5 degrees" filter would drop it and the telescope would keep looking at nothing. Once a subscription has been sent an event, it gets everything later about that event, whatever its filter says.

**Come back fast.** Kafka keeps the place of a program that vanished until a timeout. The relay signs in with a fixed member name, so after a crash it gets its topics back at once. Its unfinished webhook calls are also marked with its name, and it takes them up again as soon as it starts.

**Silence has two meanings.** No alerts could mean a quiet sky or a broken connection. NASA sends a heartbeat about once a second, so the relay watches that, and says `silent` when it stops. NASA keeps a month of old heartbeats, and the relay skips them, because they say nothing about the line now. After a minute of silence it opens a new connection, and then waits longer each time, up to five minutes, because every new connection asks NASA for a token.

**Live is not the same as up to date.** On 1 January 2027 the relay read nothing for about ten minutes on a slow line while the heartbeat came in on time, so the page said `live`. The relay now also asks NASA every 30 seconds how many alerts its group has not taken yet. `/v1/status` and `/metrics` give that number, and since when it has not been 0. If alerts wait for five minutes and none come in, the relay opens a new connection.

**Two relays can share the work.** They use the same Kafka group and the same database, and Kafka gives each topic to one of them. The heartbeat is the exception: its topic has one partition, so in the group only one relay would hear it and the other would think the line was down. Each relay reads the heartbeat by itself, outside the group.

**One alert can be followed.** Set `OTEL_EXPORTER_OTLP_ENDPOINT` to the address of a program that takes OpenTelemetry traces over HTTP, such as Jaeger, and each alert becomes one trace: when it came in, when it was stored and how many receivers want it, and each try to send it. The beginning of the trace is stored with the alert, because sending can happen much later and by another relay. Receivers appear by their id and never by their address. Nobody waits for traces. If that program is down or never answers, traces get lost and alerts go out as before. `/metrics` also shows how long alerts take from NASA into the store, and from there to the first try.

**Test alerts are off by default.** Subscriptions only get them if they ask.

**Webhook addresses are not trusted.** The relay refuses to call private network addresses, checked after the name is looked up, and does not follow redirects. Payloads are signed as described at standardwebhooks.com.

## Accounts

Other people can have receivers too. They sign in with GitHub, so there are no passwords to look after, and a second program, `accounts`, knows who they are.

**Two programs, and only one may fail.** The relay must not depend on anything new. `accounts` gives people a signed pass, and the relay checks the signature with a
public key from its settings. It never asks `accounts` anything. If that program is down, nobody can sign in, and alerts go out as before.

**The pass.** An ES256 JSON Web Token that is good for ten minutes. The relay accepts only this one algorithm, whatever the pass says about itself. It checks who made the pass, for whom, until when, and what it
allows: `receivers` for managing one's own, `remove` for deleting everything an account has. Several public keys may be good at once, so the key can be changed without a break.

**Everyone sees only their own.** Every question to the database about receivers carries the person who asks. A receiver that belongs to somebody else looks exactly like one that does not exist. The owner is a
random id. The relay does not know anybody's name.

**A receiver is asked first.** Otherwise people could aim the relay at a stranger's server. A new receiver, or one with a new address, gets a question and no alerts until it has answered. An answer that merely
repeats the whole request does not count. The address is the one that was asked: if it changes during the check, the check starts again.

**Deleting means deleting.** The relay goes first, then the account. If the relay does not answer, nothing is deleted, and the person is told. The other way round, their receivers would go on with nobody left who may
stop them. What stays is the random id, in a list of ids that no longer count, because somebody may still hold a pass for it. The same list keeps deleted people out of a restored backup, and there is one like it for deleted API keys.

**API keys** are random and long, so one quick hash is enough to store them safely. Passwords that people make up would need a slow one.

**Limits.** One person can have 5 receivers and 5 keys. Requests are counted for each address and each account, in memory, because there is one relay. Private addresses are not limited. Checks and tests are also counted for each server they go to: somebody who deletes their account and
signs in again is a new person to the relay, but the server they aim at is the same. Whoever runs the relay can block a GitHub user. Of them, only the GitHub number is kept.

**Why Java?** To learn it and to show it. In a company I would keep one language for a system this small.

## Retry rule

Wait 5 s, 15 s, 45 s, 2 min, 5 min, 15 min, 30 min, then every hour, each plus or minus 20%. Stop 24 hours after the alert was stored and mark it dead. A dead delivery can be sent again by hand. When a delivery works again after failures, the ones still waiting are tried at once. A receiver that answers with a refusal of the alert itself, such as 400, is asked five times and then left alone for that alert. `410 Gone` pauses the subscription. `Retry-After` is obeyed up to an hour.

## Filters

Missions, kinds (burst, gravitational wave, neutrino, X-ray, radio, optical, circular), alert types, largest position error, a circle on the sky, highest false alarm rate, oldest age, test alerts, and "can I see it": from this latitude and longitude, above this height, with the Sun below this height, within this many hours. A filter that needs a position fails when there is none.

## Not in scope

- Reading sky maps. Gravitational-wave alerts give a probability map, not one position, so position filters do not match them. The map link or file is passed on.
- Deciding what to observe.
- Sending alerts to NASA.

## Parts

| Folder | Job |
|---|---|
| `gcn` | Go client for NASA's stream: sign-in, topics, defaults |
| `notice` | four alert formats into one |
| `internal/sky` | angles on the sky, height above the horizon, position of the Sun |
| `internal/filter` | does this subscription want this alert |
| `internal/store` | PostgreSQL |
| `internal/ingest` | Kafka to store |
| `internal/deliver` | store to webhooks |
| `internal/api`, `internal/rpc` | HTTP and gRPC |
| `internal/sim` | a stand-in for NASA's broker and sign-in page |
| `internal/trace` | follows one alert through all of this, and measures how long it takes |
| `internal/account`, `internal/limit` | checks passes, counts requests |
| `accounts` | sign-in with GitHub, passes and API keys, in Java with Spring Boot |
| `cmd/burst-relay` | the service |
| `cmd/burstctl` | command line: watch, search, manage subscriptions |
| `cmd/gcn-sim` | the stand-in as a program |
| `cmd/lab` | the crash experiment |
