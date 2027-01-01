# Burst Relay: test plan

## What could go wrong, and the test for it

| Risk | Test |
|---|---|
| Alert lost or doubled when the relay dies | stop it at every named step, and kill it at random times |
| Alert lost when the database goes away | cut the database connection in the middle of a stream |
| A strange alert blocks the ones behind it | feed broken JSON, broken XML, zero bytes, huge numbers and random bytes, and check that the next good alert arrives |
| Topic rebuilt, offsets restart | same offsets with different content must be stored |
| An alert is missing and nobody notices | take one out of the store; `compare` must name exactly that one, and must not say all is well when it could not look |
| Comparing disturbs the relay | its group at Kafka must have the same members and the same place in every topic before and after |
| Following alerts slows them down | the program that takes the traces is gone, or takes calls and never answers; sending may take at most 100 ms more |
| A trace gives a receiver's address away | a receiver that says its own address in an error; no span may contain it |
| A change of the tables holds everybody up | somebody reads the table, as the nightly backup does; the change must give up after 5 seconds |
| Reader skips a number | many writers at once while a reader follows |
| Retraction dropped by a filter | subscription with a position filter gets the retraction |
| Update overtakes the first alert | receiver that fails the first alert several times |
| One slow receiver holds up the others | one receiver that never answers next to a fast one |
| Two relays by accident | both running against the same database |
| Token page asked too often | count requests over a simulated day |
| Wrong sky position | compare with Astropy |
| Alerts read wrongly | read all of NASA's published example notices |
| An update spoils the database | open one made before the tables had version numbers, start eight relays at once, and start an older version on newer tables |
| The clean-up removes too much | a retraction that comes months after the clean-up must still be sent |
| A backup that is no backup | a dump that fails, one that is cut short, and an upload that is refused must not count as saved |
| A new version does not start | the server must go back to the one before |
| The public record says “up” without having looked | skipped and late checks must show as gaps |
| Webhook used to reach a private network | private, loopback and link-local addresses, by number and by name |
| Ben sees or changes what Ann has | every call about receivers, as the wrong person, must answer as if there were nothing |
| A false pass is believed | 21 kinds: no signature, another algorithm, another key, too old, for somebody else, changed after signing |
| The relay is aimed at a stranger's server | a receiver that does not answer the check, answers wrongly, or repeats the request gets no alert |
| Signing in breaks, and alerts with it | stop accounts while alerts arrive, and start the relay without it |
| A deleted account leaves something behind | its receivers, keys and open sessions must all be gone, also after a restored backup |
| A restore that goes wrong leaves the relay stopped | look at the database while it is swapped, and break the line to the server in the middle; the relay must run again each time |
| Strangers fill the memory of accounts | open the sign-in's last step many times without having begun it; no session may be left |
| Somebody misuses the relay and comes back | block them, sign in again, restore a backup from before, and sign in once more |
| Two requests at once get round a limit | eight new keys or receivers at the same moment must give five |
| One person uses up the relay | 30 guesses in a row, and more streams than allowed |

## The crash experiment

**Question.** How many alerts do common ways of reading GCN lose or repeat when the program dies?

Four readers follow the same stand-in broker at the same time. Each handles an alert by posting it to a receiver that counts. All four are killed at the same moments and started again after the same wait. The kill is a real process kill.

1. **Quick start.** A new random group name at each start, reading from the newest alert. This is what the Python client does if you do not set `group.id`, together with librdkafka's default for where to start.
2. **Fixed name.** One group name, offsets committed on a 5 second timer. An offset counts as read as soon as the program is handed the alert. These are librdkafka's defaults.
3. **Commit after.** One group name, offset committed after the alert has been handled.
4. **Burst Relay.** The real service with one webhook subscription.

The first three are small Go programs that copy the rule. They are not the Python client itself.

**Two settings.** *Quick work*: handling takes 30 ms. *Slow work*: handling takes longer than the commit timer, as when a program downloads a sky map or waits for a dome. For slow work I shrink both times by ten (timer 500 ms, handling 800 ms) so that a run takes about a minute.

**Counts.** Lost: published, never reached the receiver. Repeated: reached the receiver again. For Burst Relay I count repeats twice, before and after dropping repeated `webhook-id`s. Results are given per crash, because a percentage would depend on how fast I send alerts, and NASA sends far fewer.

**Predictions, written on 31 December 2026 before any code existed**

1. Quick start loses every alert published while it is down, and repeats none.
2. Fixed name with quick work loses none or almost none, and repeats up to 5 seconds of alerts per crash.
3. Fixed name with slow work loses the alert it was handling in more than a third of crashes.
4. Commit after loses none and repeats at most one per crash.
5. Burst Relay loses none. It repeats at most one per crash before dropping repeated ids, and none after.

## Result, 31 December 2026

Five runs of each setting, 90 crashes. All counts are in `site/results.json`.

1. Right. Quick start lost 190 of the 190 alerts sent while it was down. It lost 83 more that I had not thought of: alerts it had not finished when it died, and ones that came before it was listening again.
2. Right. No losses, and 330 repeats in 30 crashes. At five alerts a second that is about two seconds of alerts per crash.
3. Right. 37 alerts lost in 60 crashes.
4. Right. No losses, 2 repeats in 90 crashes.
5. Partly wrong. No losses, and no repeats left after dropping repeated ids. But one run had 13 repeats in 12 crashes, so more than one per crash, because up to four calls can be under way at once.

While testing I also broke the code on purpose in ten ways, such as telling Kafka before storing. The tests noticed nine. The tenth, a late sender overwriting a newer result, had no test that could see it, and has one now.
