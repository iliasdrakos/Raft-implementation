# Raft KV: Κατανεμημένο Key-Value Store με τον αλγόριθμο Raft

**Πτυχιακή εργασία:** Σχεδίαση και Υλοποίηση Κατανεμημένου Key-Value Store Ανθεκτικού σε Σφάλματα με τον Αλγόριθμο Συναίνεσης Raft σε Java
**Φοιτητής:** Δράκος Ηλίας
**Επιβλέπων:** Πλατής Νικόλαος
**Συνεπιβλέπων:** Ζέστας Ορέστης
**Τμήμα:** Τμήμα Πληροφορικής και Τηλεπικοινωνιών, Πανεπιστήμιο Πελοποννήσου

Ένα cluster από κόμβους που ορίζονται σε ένα αρχείο (`cluster.conf`: όνομα, host και θύρες κάθε κόμβου, π.χ. 3, 5 ή 7 κόμβοι) συμφωνεί σε μια κοινή σειρά εντολών (`PUT`, `DEL`, `INCR`) με τον αλγόριθμο συναίνεσης Raft. Κάθε κόμβος εφαρμόζει τις εντολές με την ίδια σειρά σε ένα τοπικό key-value store, άρα όλοι καταλήγουν με τα ίδια δεδομένα. Το σύστημα συνεχίζει να λειτουργεί όσο λειτουργεί η πλειοψηφία των κόμβων. Οι αναγνώσεις (`GET`) είναι **linearizable**: ένας client δεν βλέπει ποτέ παλιά τιμή, ακόμα και όταν πέφτει ο leader ή χάνονται μηνύματα. Αυτό ελέγχεται με δικό μας client που καταγράφει ιστορικό και με checker linearizability.

---

## Πρόοδος

| Λειτουργία | Κατάσταση |
|---|---|
| Επικοινωνία κόμβων με gRPC / Protobuf (`RequestVote`, `PreVote`, `AppendEntries`, `ClientCommand`) | Ολοκληρώθηκε |
| Leader election (terms, τυχαίο election timeout, πλειοψηφία) | Ολοκληρώθηκε |
| Heartbeats και failover όταν πέσει ο leader | Ολοκληρώθηκε |
| Αποθήκευση `currentTerm` / `votedFor` στον δίσκο (ατομική εγγραφή με fsync) | Ολοκληρώθηκε |
| Log replication με consistency check και επίλυση συγκρούσεων | Ολοκληρώθηκε |
| Commit με πλειοψηφία, μόνο για entries του τρέχοντος term (NOOP στην εκλογή) | Ολοκληρώθηκε |
| Election restriction (ψήφος μόνο σε candidate με ενημερωμένο log) | Ολοκληρώθηκε |
| Key-value store ως replicated state machine (`PUT`, `DEL`, `INCR`, `GET`) | Ολοκληρώθηκε |
| Αποθήκευση του log στον δίσκο (`log.bin`) και ανάκτηση μετά από crash | Ολοκληρώθηκε |
| Ασύγχρονο AppendEntries, ένα αίτημα τη φορά ανά follower | Ολοκληρώθηκε |
| Hint στην απόρριψη AppendEntries (γρήγορος συγχρονισμός follower) | Ολοκληρώθηκε |
| **Pre-Vote** (ένας απομονωμένος κόμβος δεν ανεβάζει το term) | Ολοκληρώθηκε |
| **CheckQuorum** (ο leader παραιτείται αν δεν ακούει την πλειοψηφία) | Ολοκληρώθηκε |
| **Client sessions** (`clientId` + `seq`: μια εντολή δεν εφαρμόζεται ποτέ δύο φορές) | Ολοκληρώθηκε |
| **Linearizable GET**: μέσω log και με **ReadIndex** (χωρίς εγγραφή στο log) | Ολοκληρώθηκε |
| gRPC client (`RaftClient`) με ταυτόχρονους clients και καταγραφή ιστορικού | Ολοκληρώθηκε |
| **Checker linearizability** (`LinearizabilityChecker`) | Ολοκληρώθηκε |
| Fault injection από το terminal (`FAULT isolate / drop / delay / noreply`, `CRASH`) | Ολοκληρώθηκε |
| **Dashboard** στον browser (Spring Boot): κόμβοι, μηνύματα, timeline, εντολές και σφάλματα με κλικ | Ολοκληρώθηκε |
| Ρυθμιζόμενο cluster από αρχείο (`cluster.conf`: δικά σου ονόματα, hosts και θύρες), πειράματα με 5 κόμβους | Ολοκληρώθηκε |
| Όλο το cluster από **ένα** terminal: build, εκκίνηση, εντολές, logs ανά κόμβο | Ολοκληρώθηκε |
| Το `docker-compose.yml` παράγεται από το `cluster.docker.conf` | Ολοκληρώθηκε |
| Ζεστά gRPC channels: ένας κόμβος που κάνει restart φαίνεται στους άλλους μέσα σε 1 s | Ολοκληρώθηκε |
| **Docker Compose**: κάθε κόμβος σε δικό του container, με δικό του volume για τα δεδομένα | Ολοκληρώθηκε |
| Διαμέριση δικτύου στο Docker | Ολοκληρώθηκε |
| Διαμέριση που φαίνεται ολόκληρη στο dashboard, και διακοπές ανά σύνδεση | Ολοκληρώθηκε |
| Integration tests, CRC στο `log.bin` | Επόμενο |
| Snapshots / log compaction, benchmarks 3/5/7 κόμβων | Προγραμματισμένο |

---

## Πώς λειτουργεί

Κάθε κόμβος βρίσκεται κάθε στιγμή σε μία από τρεις καταστάσεις:

![alt text](<diagram.png>)

**Η ροή μιας εγγραφής** (π.χ. `PUT x 5`):

1. Ο client στέλνει την εντολή, μαζί με το `clientId` και το `seq` του, στον **leader**. Ένας follower απαντά «not the leader» και λέει ποιος είναι ο leader.
2. Ο leader την προσθέτει στο log του και τη γράφει στον δίσκο. Η εντολή **δεν** έχει γίνει ακόμα commit.
3. Τη στέλνει αμέσως στους followers (`AppendEntries`), χωρίς να περιμένει το επόμενο heartbeat.
4. Όταν την έχει η **πλειοψηφία**, ο leader τη θεωρεί committed.
5. Κάθε κόμβος εφαρμόζει τις committed εντολές, με τη σειρά του log, στο δικό του `KvStore`. Αν το ίδιο `clientId` + `seq` έχει ήδη εφαρμοστεί, δεν εφαρμόζεται ξανά (`DUPLICATE`) και επιστρέφεται το αποθηκευμένο αποτέλεσμα.
6. Ο leader απαντά στον client μόνο αφού η εντολή εφαρμοστεί.

**Η ροή μιας ανάγνωσης με ReadIndex** (`GET x`):

1. Μόνο ο leader απαντά, και μόνο αφού έχει κάνει commit ένα entry του δικού του term (το NOOP).
2. Κρατά το τρέχον `commitIndex` ως `readIndex`.
3. Στέλνει heartbeat και περιμένει απάντηση από πλειοψηφία, σε heartbeat που στάλθηκε **μετά** την αρχή της ανάγνωσης. Έτσι ξέρει ότι ήταν ακόμα leader.
4. Περιμένει να εφαρμοστούν όλα τα entries ως το `readIndex` και διαβάζει το δικό του `KvStore`.

Αν δεν ακούσει πλειοψηφία μέσα σε 1,5 s, η ανάγνωση **αποτυγχάνει** αντί να επιστρέψει πιθανώς παλιά τιμή.

### Ιδιότητες ασφάλειας και πού υλοποιούνται

| Ιδιότητα | Πώς εξασφαλίζεται | Κώδικας |
|---|---|---|
| **Election Safety**: το πολύ ένας leader ανά term | Μία ψήφος ανά term, που σώζεται στον δίσκο **πριν** την απάντηση | `RaftNode.onRequestVote`, `PersistentState.save` |
| **Log Matching**: ίδιο entry σε ίδια θέση σημαίνει ίδιο log μέχρι εκεί | Consistency check με `prevLogIndex` / `prevLogTerm` | `RaftLog.tryAppend` |
| **Leader Completeness**: κάθε νέος leader έχει όλα τα committed entries | Election restriction | `RaftLog.isUpToDate` |
| **State Machine Safety**: όλοι εφαρμόζουν τα ίδια entries με την ίδια σειρά | Commit μόνο entries του τρέχοντος term, NOOP στην εκλογή | `RaftNode.advanceCommitIndex`, `becomeLeader` |
| **Exactly-once εφαρμογή** εντολών με retry | Client sessions: `clientId` + `seq` στο `LogEntry`, έλεγχος στο apply | `KvStore.apply`, `KvStore.isDuplicate` |
| **Linearizable αναγνώσεις** | ReadIndex (ή GET μέσω log), followers δεν απαντούν τοπικά | `RaftNode.readIndexGet` |

### Επεκτάσεις πέρα από το βασικό Raft

| Επέκταση | Πρόβλημα που λύνει | Πηγή |
|---|---|---|
| Pre-Vote | Ένας κόμβος που γυρίζει μετά από απομόνωση δεν ρίχνει τον leader με μεγαλύτερο term | Ongaro, §9.6 |
| CheckQuorum | Ένας leader που δεν ακούει την πλειοψηφία (π.χ. χάνει μόνο τις απαντήσεις) παραιτείται, αντί να κολλήσει το cluster | Ongaro, §6.2 |
| Client sessions | Ένα retry μετά από timeout δεν εφαρμόζει την εντολή δεύτερη φορά | Ongaro, §6.3 |
| ReadIndex | Linearizable ανάγνωση χωρίς εγγραφή στο log (2 φορές πιο γρήγορη από GET μέσω log) | Ongaro, §6.4 |
| Hint στην απόρριψη | Ένας follower που έχει μείνει πίσω συγχρονίζεται σε ένα βήμα, αντί για ένα RPC ανά entry | Ongaro & Ousterhout, §5.3 |

---

## Έλεγχος linearizability

Ο `RaftClient` τρέχει N ταυτόχρονους clients, ο καθένας με δικό του session. Κάνουν τυχαία `PUT`/`GET` σε λίγα κλειδιά, και κάθε `PUT` γράφει μοναδική τιμή. Για κάθε πράξη γράφεται στο ιστορικό (CSV) η αρχή, το τέλος και το αποτέλεσμα: `ok`, `fail` (σίγουρα δεν έγινε) ή `unknown` (ίσως έγινε).

Ο `LinearizabilityChecker` ψάχνει, για κάθε κλειδί, μία σειρά των πράξεων που να εξηγεί όλα τα αποτελέσματα και να σέβεται τον πραγματικό χρόνο. Χρησιμοποιεί τον αλγόριθμο των Wing & Gong με την κρυφή μνήμη του Lowe. Ένα `unknown` PUT μπορεί να συνέβη οποιαδήποτε στιγμή μετά την αρχή του ή και ποτέ. Ο ίδιος ο checker ελέγχθηκε με χειροποίητα ιστορικά, με αλλοιωμένα πραγματικά ιστορικά και με 650 τυχαία ιστορικά, συγκρίνοντας με ανεξάρτητη υλοποίηση και με εξαντλητική αναζήτηση.

| Run | Σφάλματα | Πράξεις | Αποτέλεσμα |
|---|---|---|---|
| Crash του leader | CRASH | 8.659 | linearizable, 3 διπλά που έπιασαν τα sessions |
| Απώλεια μηνυμάτων | 50% στον leader και σε έναν follower | 894 | linearizable, throughput ÷10 |
| Τρία σφάλματα του leader σε 30 s | CRASH, isolate, noreply | 1.155 | linearizable, 3 αλλαγές leader |
| ReadIndex με απομονωμένο leader | CRASH, isolate | 603 | linearizable· ο απομονωμένος leader απέρριψε τα GET αντί να δώσει παλιά τιμή |
| **Αρνητικό τεστ**: GET τοπικά από οποιονδήποτε κόμβο | κανένα | 11.746 | **VIOLATION** και στα 3 κλειδιά, 17% αποδεδειγμένα παλιές αναγνώσεις |

Το αρνητικό τεστ δείχνει ότι η διάταξη μέτρησης (client, ιστορικό, checker) πράγματι πιάνει ένα πραγματικό λάθος. Λεπτομέρειες, χρονολόγια και logs βρίσκονται στην αναφορά της πτυχιακής.

## Dashboard

Κάθε κόμβος ανοίγει έναν μικρό HTTP server (Spring Boot) δίπλα στον gRPC server, στη θύρα HTTP της γραμμής του στο `cluster.conf`. Η σελίδα `http://127.0.0.1:8081/dashboard.html` (από οποιονδήποτε κόμβο) ρωτά τον κόμβο ποια είναι τα μέλη του cluster (`GET /cluster`), μετά ρωτά όλους τους κόμβους κάθε 400 ms και δείχνει:

- τους κόμβους με τον ρόλο, το term, το log και το commit τους, και τα μηνύματα ανάμεσά τους (με επιλογή αργής κίνησης, μόνο στην οθόνη)·
- για τον επιλεγμένο κόμβο: ψήφο, τελευταία εκλογή και τι ξέρει για κάθε peer·
- **Timeline** με τα γεγονότα όλων των κόμβων σε μία σειρά, και **Terminal** για εντολές (`PUT x 5`, `GET x`, ...)·
- σφάλματα με δεξί κλικ σε κόμβο: `Isolate`, `Drop %`, `Delay`, `NoReply`, `Off`, `Crash`. Με `Delay`, οι κουκκίδες στις γραμμές του κόμβου αργούν όσο το delay, και κάτω από τον κόμβο γράφει `+50 ms`·
- **διαμερισμός δικτύου:** `⚔ Split the cluster…` στα Presets, π.χ. `tripoli, nafplio, sparti`· οι υπόλοιποι γίνονται η άλλη πλευρά, και το `✚ Heal all` τον αίρει. Κάθε σελίδα δείχνει την πλευρά του **δικού της** κόμβου: στο `:8081` (tripoli) η πλειοψηφία με τον leader της, στο `:8083` (kalamata) η μειοψηφία χωρίς leader. Οι κόμβοι της άλλης πλευράς μένουν στη σελίδα, θαμποί, στο πλαίσιο `✂ other side` δεξιά· με κλικ σε έναν από αυτούς, τα στοιχεία του έχουν σύνδεσμο «open its dashboard» για τη σελίδα της δικής του πλευράς. Τα RPC κόβονται μέσα στον κόμβο (`FaultInjector`), οπότε το HTTP του dashboard δουλεύει κανονικά προς όλους·
- αν σταματήσει να απαντά ο κόμβος από τον οποίο άνοιξε η σελίδα η σελίδα μεταφέρεται μόνη της στον επόμενο κόμβο που απαντά. Αυτό ισχύει και με F5: ένας service worker κρατά αντίγραφο της σελίδας στον browser, οπότε η σελίδα ανοίγει ακόμα κι όταν ο κόμβος της έχει πέσει, και μεταφέρεται·
- ένας κόμβος που ξεκινά ξανά όσο διαρκεί ένας διαμερισμός επιστρέφει στην πλευρά του (η σελίδα του ξαναστέλνει το `partition`)·
- αν δεν απαντά **κανένας** κόμβος (`docker compose stop`, `./cluster.sh stop`), η σελίδα γράφει «The cluster is not running» αντί να δείχνει την τελευταία κατάσταση σαν να ήταν τρέχουσα, και συνεχίζει να ρωτάει. Μόλις απαντήσει ένας κόμβος, ξαναφορτώνεται από αυτόν, με νέο timeline.

API ανά κόμβο: `GET /status`, `GET /events?after=N`, `GET /cluster`, `POST /fault`, `POST /command`, `POST /crash`.

---

## Τεχνολογίες

- **Java 21**, **Maven**
- **gRPC 1.68.1** και **Protocol Buffers 3.25.5** για την επικοινωνία κόμβων και clients
- **Spring Boot 3.3.2** μόνο για το HTTP API του dashboard
- **JUnit 5** για τα tests

## Δομή του project

```
raft-kv/
├── pom.xml
├── cluster.conf                         τα μέλη του cluster: όνομα, host, θύρα gRPC, θύρα HTTP
├── cluster.sh                           όλο το cluster από ένα terminal
├── docker.sh                            γράφει το docker-compose.yml από το cluster.docker.conf
├── Dockerfile                           image ενός κόμβου
├── docker-compose.yml                   οι 5 κόμβοι ως containers, ο καθένας με δικό του volume
├── cluster.docker.conf                  το cluster.conf μέσα στο Docker
├── partition.sh                         διαμέριση δικτύου στο Docker
├── src/main/proto/raft.proto            το συμβόλαιο: μηνύματα και RPC
├── src/main/java/gr/uop/ds/raft/
│   ├── Raft.java                        main: ξεκινάει gRPC server + κόμβο, διαβάζει εντολές από το terminal
│   ├── ClusterConfig.java               διαβάζει το cluster.conf (ή -Draft.nodes / -Draft.cluster) και ελέγχει τα λάθη του
│   ├── RaftServiceImpl.java             δέχεται τα RPC και τα προωθεί στον RaftNode
│   ├── RaftNode.java                    ο αλγόριθμος: εκλογές, Pre-Vote, CheckQuorum, replication, commit, ReadIndex
│   ├── RaftLog.java                     το log και οι κανόνες του (consistency check, συγκρούσεις)
│   ├── LogStorage.java                  αποθήκευση του log στον δίσκο (log.bin)
│   ├── PersistentState.java             αποθήκευση currentTerm / votedFor (tmp + fsync + atomic move)
│   ├── KvStore.java                     η state machine: key-value store με client sessions
│   ├── FaultInjector.java               fault injection σε επίπεδο gRPC (isolate, drop, delay, noreply)
│   ├── NodeLogger.java                  logs με χρόνο, term, ρόλο και κατηγορία (και τα 500 τελευταία για το dashboard)
│   ├── NodeStatus.java                  στιγμιότυπο της κατάστασης ενός κόμβου (STATUS και dashboard)
│   ├── Stats.java                       μετρήσεις για την εντολή STATS
│   ├── RaftClient.java                  ξεχωριστός gRPC client: ταυτόχρονοι clients, ιστορικό CSV
│   ├── LinearizabilityChecker.java      checker linearizability (Wing & Gong + Lowe)
│   └── admin/                           HTTP API του dashboard (DashboardServer, AdminController, dto/)
├── src/main/resources/static/dashboard.html   η σελίδα του dashboard
├── src/main/resources/static/sw.js           κρατά αντίγραφο της σελίδας στον browser
└── src/test/java/gr/uop/ds/raft/
    ├── RaftLogTest.java                 14 tests
    ├── KvStoreTest.java                 6 tests
    └── LogStorageTest.java              3 tests
```

Κάθε κόμβος κρατά την κατάστασή του στο `data/<όνομα>/` (`state.txt`, `log.bin`). Για καθαρή εκκίνηση: `./cluster.sh clean` (σβήνει `data/` και `logs/`).

---

## Εκτέλεση

Υπάρχουν δύο τρόποι: το `cluster.sh`, που τρέχει όλους τους κόμβους ως διεργασίες Java στον υπολογιστή σου, και το **Docker**, όπου κάθε κόμβος έχει δικό του container. Η ενότητα 0 λέει τι εγκαθιστάς για τον καθένα.

### 0. Εγκατάσταση των εργαλείων

| Τρόπος | Τι χρειάζεται | Λειτουργικό |
|---|---|---|
| `cluster.sh` (ενότητα 2) | Git, **Java 21** (JDK, όχι μόνο JRE), **Maven** 3.6.3 ή νεότερο, bash, curl | Linux. Στα Windows μέσα σε WSL2. Στο macOS λείπει το `setsid`, άρα εκεί προτίμησε το Docker |
| Docker (ενότητα 4) | Git, **Docker** με **Compose v2** (η εντολή `docker compose`, όχι η παλιά `docker-compose`), bash για τα `docker.sh` και `partition.sh` | Linux, Windows, macOS. Java και Maven δεν χρειάζονται: το compile γίνεται μέσα στο image |
| IDE (προαιρετικά) | VS Code με το *Extension Pack for Java*, ή IntelliJ IDEA. Θέλει Java 21 και Maven | όλα |

#### Linux (Ubuntu, Linux Mint, Debian)

**Java, Maven, Git, curl:**

```bash
sudo apt update
sudo apt install git curl openjdk-21-jdk maven
```

**Docker Engine** από το αποθετήριο του Docker (οι οδηγίες του Docker για Ubuntu· δουλεύουν και στο Linux Mint, γιατί το `UBUNTU_CODENAME` δίνει την έκδοση Ubuntu πάνω στην οποία βασίζεται). Στο Debian, άλλαξε το `ubuntu` σε `debian` στις δύο διευθύνσεις.

```bash
sudo apt install ca-certificates curl
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
sudo tee /etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
sudo apt update
sudo apt install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
```

**Docker χωρίς `sudo`:** ο χρήστης μπαίνει στην ομάδα `docker`. Ισχύει από το **επόμενο login** (αποσύνδεση και σύνδεση, ή επανεκκίνηση)· ένα νέο terminal δεν αρκεί.

```bash
sudo usermod -aG docker $USER
```

Η ομάδα `docker` δίνει ουσιαστικά δικαιώματα root, γιατί ο daemon του Docker τρέχει ως root. Σε δικό σου μηχάνημα είναι το συνηθισμένο.

#### Windows

1. **Git for Windows** (https://git-scm.com/download/win). Μαζί έρχεται το **Git Bash**, όπου τρέχουν τα `docker.sh` και `partition.sh`. Πριν από το `git clone`, γράψε στο Git Bash:
   ```bash
   git config --global core.autocrlf input
   ```
   Χωρίς αυτό, το Git μπορεί να γράψει τα `.sh` με τέλος γραμμής των Windows, και το bash τα απορρίπτει (δες «Συνηθισμένα προβλήματα»).
2. **Docker Desktop** (https://www.docker.com/products/docker-desktop/), με το WSL 2 backend. Αν ζητήσει WSL, σε PowerShell ως διαχειριστής: `wsl --install`, και επανεκκίνηση. Το Docker Desktop πρέπει να είναι ανοιχτό για να δουλεύει το `docker`.
3. Προαιρετικά, για IDE ή για εκτέλεση χωρίς Docker: **Java 21** (Temurin, https://adoptium.net, με επιλεγμένο το «Set JAVA_HOME»· ή `winget install EclipseAdoptium.Temurin.21.JDK`) και **Maven** (https://maven.apache.org/download.cgi: αποσυμπίεση του zip και ο φάκελος `bin` στο `Path`).

Το `cluster.sh` δεν τρέχει στο Git Bash (θέλει `setsid` και `mkfifo`). Στα Windows χρησιμοποίησε το Docker, ή το `cluster.sh` μέσα σε WSL2 (Ubuntu), με τις οδηγίες του Linux.

#### macOS

Docker Desktop για Mac (https://www.docker.com/products/docker-desktop/). Για IDE ή εκτέλεση χωρίς Docker, με Homebrew:

```bash
brew install openjdk@21 maven
export PATH="$(brew --prefix openjdk@21)/bin:$PATH"   # και στο ~/.zshrc, για να μείνει
```

#### Έλεγχος

```bash
git --version
java -version              # 21.x
mvn -v                     # η γραμμή "Java version" πρέπει να λέει 21
docker --version
docker compose version     # v2.x
docker run --rm hello-world
```

Αν το `mvn -v` δείχνει άλλη Java από το `java -version`, το Maven διαβάζει το `JAVA_HOME`: βάλε το `JAVA_HOME` στον φάκελο του JDK 21.

#### Πρώτη εκτέλεση

```bash
git clone https://github.com/iliasdrakos/Raft-implementation.git
cd Raft-implementation

# με Docker
./docker.sh
docker compose up -d --build

# ή με το cluster.sh (Linux)
./cluster.sh start
```

Μετά, άνοιξε `http://127.0.0.1:8081/dashboard.html`. Τα scripts είναι ήδη εκτελέσιμα στο git· αν το σύστημα αρχείων σου το χάσει, `chmod +x cluster.sh docker.sh partition.sh`, ή τρέξε τα ως `bash cluster.sh ...`.

#### Συνηθισμένα προβλήματα

| Μήνυμα | Αιτία | Λύση |
|---|---|---|
| `permission denied while trying to connect to the Docker daemon socket` | ο χρήστης δεν είναι στην ομάδα `docker`, ή δεν έχει γίνει νέο login | `sudo usermod -aG docker $USER`, αποσύνδεση και σύνδεση |
| `/usr/bin/env: 'bash\r': No such file or directory` | τα `.sh` έχουν τέλος γραμμής των Windows | `git config --global core.autocrlf input` και νέο clone, ή `sed -i 's/\r$//' *.sh` |
| `./cluster.sh: Permission denied` | το αρχείο δεν είναι εκτελέσιμο | `chmod +x cluster.sh`, ή `bash cluster.sh start` |
| `release version 21 not supported` ή `invalid target release: 21` | το Maven τρέχει με παλιότερη Java | `JAVA_HOME` στο JDK 21, έλεγχος με `mvn -v` |
| `port is already allocated` ή `Address already in use` | τρέχει ήδη ένα cluster (π.χ. `cluster.sh` και Docker μαζί) | `./cluster.sh stop` ή `docker compose down` |
| `Cannot connect to the Docker daemon` | ο daemon δεν τρέχει | Linux: `sudo systemctl start docker`. Windows και macOS: άνοιξε το Docker Desktop |
| `WARNING ... Failed to resolve name` στην εκκίνηση του Docker | τα containers ξεκινούν μαζί, και ένα όνομα υπάρχει στο DNS μόνο όταν ξεκινήσει το container του | τίποτα: σβήνει σε λίγα δευτερόλεπτα |
| `network raft-kv_default not found` στο `partition.sh` | `docker-compose.yml` από παλιότερη έκδοση | `./docker.sh` και `docker compose up -d` |
| το VS Code δείχνει σφάλματα, ενώ το `mvn compile` περνά | ο Java Language Server κράτησε παλιά κατάσταση | `mvn compile` μία φορά, μετά Command Palette → *Java: Clean Java Language Server Workspace* |
| το dashboard δείχνει την παλιά σελίδα μετά από `--build` | η ανοιχτή καρτέλα τρέχει τον κώδικα που φόρτωσε | F5 |

### 1. Ποιοι κόμβοι: `cluster.conf`

Οι κόμβοι **δεν** είναι σταθεροί στον κώδικα. Ορίζονται στο `cluster.conf`, μία γραμμή ανά κόμβο: όνομα, host, θύρα gRPC (επικοινωνία κόμβων και clients), θύρα HTTP (dashboard).

```
# name      host        gRPC    HTTP
tripoli     127.0.0.1   50051   8081
nafplio     127.0.0.1   50052   8082
kalamata    127.0.0.1   50053   8083
sparti      127.0.0.1   50054   8084
korinthos   127.0.0.1   50055   8085
```

Για να αλλάξεις το cluster αλλάζεις μόνο αυτό το αρχείο. Για 3 κόμβους κρατάς 3 γραμμές, για 7 προσθέτεις 2. Τα ονόματα και οι θύρες είναι όποια θέλεις. Κανόνες:

- Ακριβώς 4 στήλες ανά γραμμή. Ό,τι ακολουθεί το `#` είναι σχόλιο, και οι κενές γραμμές αγνοούνται.
- Τα ονόματα είναι μοναδικά, και κάθε `host:θύρα` (gRPC ή HTTP) εμφανίζεται μία φορά. Στο ίδιο μηχάνημα οι θύρες πρέπει να διαφέρουν.
- Ο host έχει μόνο γράμματα, ψηφία, `-` και `.`, **όχι** `_`: το gRPC δεν βρίσκει host με `_`. Στο Docker ο host είναι το όνομα του κόμβου, άρα εκεί ισχύει και για το όνομα (`<name>-<surname>`, όχι `<name>_<surname>`).
- Ένα λάθος σταματά τον κόμβο στην εκκίνηση, με τη γραμμή που φταίει, π.χ. `cluster.conf:4: duplicate name "sparti"`.
- **Όλοι** οι κόμβοι και ο client διαβάζουν το **ίδιο** αρχείο. Με διαφορετικά αρχεία, κάθε κόμβος μετράει άλλη πλειοψηφία, και μπορούν να βγουν δύο leaders στο ίδιο term.

Μπορείς να έχεις και περισσότερα αρχεία, π.χ. `cluster3.conf` και `cluster7.conf`, και να διαλέγεις με `CONF=cluster7.conf ./cluster.sh start`.

### 2. Εκτέλεση με το `cluster.sh`

Το `cluster.sh` κάνει για το project ό,τι ένα `Makefile` για ένα πρόγραμμα σε C: μία εντολή για κάθε δουλειά. Η πρώτη φορά θέλει `chmod +x cluster.sh`.

Κάθε εντολή κάνει τη δουλειά της και **επιστρέφει στο bash**. Εξαίρεση είναι το `start` και το `logs`, που μένουν και δείχνουν τα logs (Ctrl+C σταματά μόνο την προβολή· οι κόμβοι συνεχίζουν).

| Εντολή | Τι κάνει |
|---|---|
| `./cluster.sh start` | Build, εκκίνηση **όλων** των κόμβων του `cluster.conf` στο παρασκήνιο, αναμονή μέχρι να απαντήσουν όλοι, και μετά δείχνει τα logs όλων |
| `./cluster.sh start <όνομα>` | Ξεκινά ξανά έναν κόμβο, π.χ. μετά από crash |
| `./cluster.sh stop [όνομα]` | Κανονικός τερματισμός όλων ή ενός κόμβου (όχι crash) |
| `./cluster.sh crash <όνομα>` | Σκοτώνει έναν κόμβο αμέσως (`kill -9`), όπως το `Crash` του dashboard |
| `./cluster.sh status` | Ποιοι κόμβοι τρέχουν, με PID και διεύθυνση |
| `./cluster.sh cmd <όνομα> ΕΝΤΟΛΗ` | Η εντολή πάει στον κόμβο σαν να γράφτηκε στο δικό του terminal, π.χ. `cmd tripoli STATUS`, `cmd sparti BENCH 500`. Τυπώνει την απάντηση του κόμβου και επιστρέφει. |
| `./cluster.sh logs [όνομα]` | Παρακολούθηση των logs όλων ή ενός κόμβου |
| `./cluster.sh clean` | Σταματά τους κόμβους και σβήνει `data/` και `logs/`: εντελώς νέο cluster |
| `./cluster.sh build` | Μόνο compile (`mvn compile` και η λίστα με τα jars). Δεν ξεκινά κόμβους. |
| `./cluster.sh` | Βοήθεια |

Οι κόμβοι τρέχουν σε δικό τους session (`setsid`): συνεχίζουν και όταν κλείσει το terminal, ώσπου να δώσεις `./cluster.sh stop`.

**Logs:** η έξοδος κάθε κόμβου γράφεται στο `logs/<όνομα>.log`. Σε κάθε εκκίνηση το αρχείο συνεχίζει (δεν σβήνεται) με μια γραμμή `===== <ώρα> start <όνομα> =====`. Το `cmd` δείχνει μόνο την απάντηση της εντολής, όχι τα γεγονότα (τις γραμμές που αρχίζουν με ώρα).

**Μνήμη:** κάθε κόμβος είναι ξεχωριστή JVM. Το script βάζει όριο `-Xmx256m -XX:+UseSerialGC`. Χωρίς όριο, με 5 JVM στο ίδιο μηχάνημα η RAM γεμίζει, το σύστημα πάει σε swap και οι κόμβοι αρχίζουν να μοιάζουν νεκροί ο ένας στον άλλον.

**Επιπλέον ρυθμίσεις** (περνούν σε όλους τους κόμβους):

```bash
RAFT_OPTS="-Draft.heartbeat=100 -Draft.checkQuorum=false" ./cluster.sh start   # διακόπτες (βλ. παρακάτω)
JAVA_OPTS="-Xmx384m -XX:+UseSerialGC" ./cluster.sh start                       # μνήμη ανά κόμβο
CONF=cluster7.conf ./cluster.sh start                                          # άλλο αρχείο κόμβων
```

Το default του `RAFT_OPTS` είναι `-Draft.heartbeat=100`. Αν το αλλάξεις, ξαναβάλε το heartbeat μέσα.

**Dashboard:** `http://127.0.0.1:8081/dashboard.html`, ή η θύρα HTTP οποιουδήποτε κόμβου. Το `start` τυπώνει τη διεύθυνση όταν απαντήσουν όλοι.

### 3. Χωρίς το script (ένας κόμβος ανά terminal)

Για debugging, ή όπου δεν υπάρχει bash. Ένα terminal ανά γραμμή του `cluster.conf`, με το όνομα του κόμβου στο `exec.args`:

```bash
MAVEN_OPTS="-Xmx256m -XX:+UseSerialGC" mvn -q exec:java "-Dexec.mainClass=gr.uop.ds.raft.Raft" "-Dexec.args=tripoli" "-Draft.config=cluster.conf" "-Draft.heartbeat=100"
```

Με `exec:java` ο κόμβος τρέχει μέσα στη JVM του Maven, γι' αυτό η μνήμη μπαίνει στο `MAVEN_OPTS` και όχι στα `-D...`. Για log σε αρχείο, πρόσθεσε στο τέλος `"-Draft.color=false" 2>&1 | tee -a logs/tripoli.log`. Ξεκίνα πειράματα αφού **όλοι** οι κόμβοι τυπώσουν `dashboard API on ...`.

**Tests:** `mvn test`

### 4. Με Docker Compose

Χρειάζεται μόνο **Docker** (σε Windows και macOS το Docker Desktop, και Git Bash για το `docker.sh`). Το compile γίνεται μέσα στο image, άρα δεν χρειάζονται Java και Maven στον υπολογιστή. Κάθε κόμβος τρέχει σε δικό του container, με δική του διεύθυνση δικτύου, και οι κόμβοι βρίσκουν ο ένας τον άλλον με το **όνομα** της υπηρεσίας.

Οι κόμβοι γράφονται **μόνο** στο `cluster.docker.conf`. Το `docker.sh` γράφει από αυτό το `docker-compose.yml` (μία υπηρεσία ανά γραμμή), και όλα τα υπόλοιπα γίνονται με το `docker compose`. Η πρώτη φορά θέλει `chmod +x docker.sh`.

```bash
./docker.sh                      # docker-compose.yml από το cluster.docker.conf (ξανά, όποτε αλλάζεις κόμβους)
docker compose up -d --build     # build και εκκίνηση όλων στο παρασκήνιο, επιστρέφει στο bash
docker compose logs -f           # τα logs όλων (Ctrl+C σταματά μόνο την προβολή)
```

Dashboard: `http://127.0.0.1:<http_port_που_έχεις_βάλει_στο_conf>/dashboard.html`

| Εντολή | Τι κάνει |
|---|---|
| `./docker.sh` | Γράφει το `docker-compose.yml` από το `cluster.docker.conf`. Για άλλο αρχείο: `CONF=cluster7.docker.conf ./docker.sh` |
| `docker compose up -d --build` | Build και εκκίνηση όλων στο παρασκήνιο· επιστρέφει στο bash |
| `docker compose logs -f [όνομα]` | Τα logs όλων ή ενός κόμβου. Το Ctrl+C σταματά μόνο την προβολή. |
| `docker compose ps` | Ποιοι κόμβοι τρέχουν |
| `docker compose stop <όνομα>` | Κανονικός τερματισμός ενός κόμβου |
| `docker compose kill <όνομα>` | Crash: το container σκοτώνεται αμέσως (SIGKILL) |
| `docker compose start <όνομα>` | Ξεκινά ξανά έναν κόμβο. Τα δεδομένα του παραμένουν. |
| `docker compose down` | Σταματά και σβήνει τα containers. Τα δεδομένα (volumes) **μένουν**: στο επόμενο `up` οι κόμβοι συνεχίζουν από το term και το log που είχαν. |
| `docker compose down -v` | Το ίδιο, αλλά σβήνει και τα δεδομένα: εντελώς νέο cluster από το term 0 |

Οι εντολές προς έναν κόμβο δίνονται και από το **Terminal** του dashboard. Εναλλακτικά, μπορείς να συνδεθείς στο terminal του ίδιου του κόμβου με `docker attach --sig-proxy=false <όνομα>` (στο Git Bash: `winpty docker attach --sig-proxy=false <όνομα>`). Το Ctrl+C αποσυνδέει χωρίς να σταματήσει τον κόμβο.

**Τα αρχεία:**

- `Dockerfile`: δύο στάδια. Στο πρώτο (`maven:3.9-eclipse-temurin-21`) γίνεται το compile. Το `pom.xml` αντιγράφεται πρώτο, ώστε οι βιβλιοθήκες να κατεβαίνουν μόνο όταν αλλάζει. Στο δεύτερο (`eclipse-temurin:21-jre`) μπαίνουν μόνο οι κλάσεις, τα jars και το `cluster.docker.conf`.
- `cluster.docker.conf`: ίδια μορφή με το `cluster.conf`, αλλά ο host είναι το όνομα της υπηρεσίας (`tripoli tripoli 50051 8081`). Όλοι οι κόμβοι ακούν gRPC στην 50051, γιατί ο καθένας έχει δική του διεύθυνση. Οι θύρες HTTP διαφέρουν, για να εκτεθούν στον υπολογιστή χωρίς σύγκρουση.
- `docker-compose.yml`: **το γράφει το `docker.sh`** από το `cluster.docker.conf`, μην το αλλάζεις με το χέρι. Οι κοινές ρυθμίσεις γράφονται μία φορά (`x-node`), και κάθε κόμβος προσθέτει το όνομά του, τη θύρα HTTP, το volume του και τη MAC του. Το `cluster.docker.conf` μπαίνει σε κάθε container ως `cluster.conf` (bind mount), οπότε για νέο κόμβο δεν χρειάζεται νέο image. Το `name: raft-kv` κρατά το όνομα του δικτύου `raft-kv_default` όπως κι αν λέγεται ο φάκελος (το χρειάζεται το `partition.sh`).

**Ρυθμίσεις του compose και γιατί υπάρχουν:**

| Ρύθμιση | Γιατί |
|---|---|
| `-Draft.httpAddress=0.0.0.0` | Μέσα στο container ο HTTP server πρέπει να ακούει σε όλες τις διευθύνσεις, αλλιώς δεν φτάνει κανείς σε αυτόν. |
| `ports: "127.0.0.1:8081:8081"` | Το dashboard εκτίθεται **μόνο** στον ίδιο υπολογιστή, γιατί από εκεί γίνονται `FAULT` και `CRASH` χωρίς έλεγχο πρόσβασης. |
| `-Draft.publicHost=127.0.0.1` | Το `GET /cluster` δίνει στη σελίδα διευθύνσεις που ανοίγει ο browser, όχι τα εσωτερικά ονόματα του Docker. |
| `-Dsun.net.inetaddr.ttl=1` | Αν ένας κόμβος πάρει νέα διεύθυνση, οι άλλοι το μαθαίνουν μέσα σε 1 s. Οι **αποτυχημένες** αναζητήσεις ονομάτων δεν κρατιούνται καθόλου: αυτό ρυθμίζεται στην αρχή της `main` (`networkaddress.cache.negative.ttl=0`), γιατί η JVM αγνοεί την αντίστοιχη ρύθμιση `-D...`. |
| `mac_address` σταθερή ανά κόμβο | Χωρίς αυτήν, το Docker δίνει νέα τυχαία MAC σε κάθε εκκίνηση, και οι άλλοι κόμβοι στέλνουν για λίγα δευτερόλεπτα στην παλιά. Με σταθερή MAC, ένας κόμβος που ξεκινά ξανά ακολουθεί τον leader σε λιγότερο από 1 s. Χρειάζεται σχετικά νέα έκδοση του Docker Compose. |
| `-Xmx256m -XX:+UseSerialGC`, `mem_limit: 400m` | Όριο μνήμης ανά κόμβο, όπως και στο `cluster.sh`. |
| `LOGGING_LEVEL_IO_GRPC: ERROR` | Χωρίς αυτό, το gRPC γεμίζει τα logs με προειδοποιήσεις όσο ένας κόμβος είναι κάτω. |
| `TZ: Europe/Athens` | Οι ώρες στα logs είναι ίδιες με την ώρα του υπολογιστή. |

Για άλλον αριθμό κόμβων αλλάζεις **μόνο** το `cluster.docker.conf`, και μετά `./docker.sh` και `docker compose up -d --build`.

**Στο Git Bash των Windows:** μια διαδρομή που αρχίζει με `/` μετατρέπεται σε διαδρομή των Windows πριν φτάσει στο container. Γράψε `//` στην αρχή (π.χ. `docker compose exec tripoli cat //proc/net/arp`) ή βάλε `MSYS_NO_PATHCONV=1` πριν από την εντολή.

**Διαμέριση δικτύου:** το `partition.sh` μεταφέρει κόμβους σε ένα δεύτερο δίκτυο (`raft-side`). Μέσα σε κάθε δίκτυο οι κόμβοι επικοινωνούν κανονικά, ενώ ανάμεσα στα δύο δεν περνά τίποτα.

```bash
./partition.sh split <node1> <node2>     # node1 και node2 μιλούν μόνο μεταξύ τους
./partition.sh show                      # ποιος κόμβος είναι σε ποιο δίκτυο
./partition.sh heal                      # όλοι πίσω στο κοινό δίκτυο
```

Το script τυπώνει την ώρα κάθε μετακίνησης, για σύγκριση με τα logs. Περιορισμοί της μεθόδου:
- Οι κόμβοι του δεύτερου δικτύου **δεν φαίνονται στο dashboard** όσο κρατά η διαμέριση (εμφανίζονται «down»). Τα logs τους φαίνονται κανονικά.
- Οι κόμβοι μετακινούνται ένας ένας (~0,7 s ο καθένας). Αυτό ισχύει και στην επαναφορά, που περνά έτσι από ενδιάμεσες διαμερίσεις.
- Στο δεύτερο δίκτυο ένας κόμβος παίρνει άλλη διεύθυνση, και οι ανοιχτές συνδέσεις προς την παλιά χρειάζονται 2–4 s ώσπου να εγκαταλειφθούν.

### Διακόπτες

Κάθε μηχανισμός μπορεί να κλείσει, ώστε να φαίνεται στα πειράματα τι ακριβώς προσφέρει. Οι διακόπτες δίνονται στην εκκίνηση με `-D...`, π.χ. `"-Draft.checkQuorum=false"`. Με το script μπαίνουν στο `RAFT_OPTS`. Η γραμμή `timing:` στην αρχή του log δείχνει τι ισχύει, π.χ.:

```
timing: heartbeat=100 ms, election timeout=1500-3000 ms, pre-vote=on, check-quorum=on, read-index=on, unsafe-reads=false
```

Αν ένας διακόπτης γραφτεί λάθος (π.χ. `checkQuorm`), αγνοείται χωρίς μήνυμα. Γι' αυτό η γραμμή `timing:` αξίζει έλεγχο πριν από κάθε πείραμα.

**Μηχανισμοί του αλγορίθμου** (στους κόμβους):

| Διακόπτης | Default | Ανοιχτός (`true`) | Κλειστός (`false`) | Τι φάνηκε στα πειράματα |
|---|---|---|---|---|
| `raft.prevote` | `true` | Πριν από εκλογή, ο κόμβος ρωτά πρώτα αν θα κέρδιζε. Ανεβάζει term μόνο αν πάρει πλειοψηφία. | Κάθε election timeout ανεβάζει το term. Ένας απομονωμένος κόμβος ανεβάζει συνέχεια term και, όταν επιστρέψει, ρίχνει τον leader. | Απομονωμένος κόμβος: 20 αποτυχημένα pre-votes σε 45 s, term σταθερό. Αλλάζει και ενώ τρέχει ο κόμβος, με `PREVOTE on/off`. |
| `raft.checkQuorum` | `true` | Ο leader παραιτείται αν δεν ακούσει την πλειοψηφία για `raft.electionMin` ms (1,5 s). | Ο leader μένει leader όσο στέλνει heartbeats, ακόμα κι αν δεν του απαντά κανείς. | Με `FAULT noreply` στον leader: χωρίς CheckQuorum το cluster κόλλησε για πάντα (91 s, 0 εκλογές). Με CheckQuorum: παραίτηση σε 1,5 s, νέος leader σε 4,2 s. |
| `raft.readIndex` | `true` | Το `GET` απαντιέται με ReadIndex, χωρίς εγγραφή στο log. | Το `GET` γράφεται στο log σαν εντολή και απαντιέται όταν γίνει commit. | Και τα δύο linearizable. ReadIndex: p50 3 ms, 250 GET/s, 0 εγγραφές στο log. Μέσω log: p50 6 ms, 125 GET/s, +500 εγγραφές ανά 500 GET. |
| `raft.unsafeReads` | `false` | **Σκόπιμα λάθος:** κάθε κόμβος, και οι followers, απαντά στο `GET` από την τοπική του κατάσταση. | Κανονική λειτουργία: απαντά μόνο ο leader. | **Μόνο για το αρνητικό τεστ.** Με `client.readAnyNode`: VIOLATION, 17% αποδεδειγμένα παλιές αναγνώσεις. Ποτέ ανοιχτός σε κανονική χρήση. |

**Χρόνοι** (σε ms, στους κόμβους):

| Διακόπτης | Default | Τι ορίζει | Σημείωση |
|---|---|---|---|
| `raft.heartbeat` | `500` | Κάθε πόσο ο leader στέλνει heartbeat | Στα πειράματα 100. Μικρότερο σημαίνει πιο γρήγορη ανίχνευση και μικρότερη ουρά, αλλά περισσότερα μηνύματα. |
| `raft.electionMin` / `raft.electionMax` | `1500` / `3000` | Όρια του τυχαίου election timeout | Πρέπει να είναι πολύ μεγαλύτερα από το heartbeat και τον χρόνο ενός RPC (Raft §5.6). |

**Cluster και dashboard** (στους κόμβους και στον `RaftClient`, ίδια τιμή σε όλους):

| Διακόπτης | Default | Τι ορίζει |
|---|---|---|
| `raft.config` | — | Το αρχείο των κόμβων, π.χ. `cluster.conf` (το `cluster.sh` το δίνει μόνο του). **Ο κανονικός τρόπος.** |
| `raft.cluster` | — | Χωρίς αρχείο: ρητή λίστα, π.χ. `node1=10.0.0.1:50051,node2=10.0.0.2:50051` |
| `raft.nodes` | `3` | Χωρίς αρχείο και χωρίς λίστα: `node1..nodeN` στο `localhost`, θύρες `50051..5005N` |
| `raft.http` | `true` | Με `false` δεν ξεκινά το HTTP API (ούτε το dashboard) |
| `raft.httpPort` | 4η στήλη του `cluster.conf` | Αλλάζει τη θύρα HTTP ενός κόμβου. Χωρίς αρχείο: `8080 + (gRPC θύρα − 50050)` |

Όλοι οι κόμβοι πρέπει να ξεκινούν με την **ίδια** λίστα μελών. Με διαφορετική λίστα, κάθε κόμβος μετράει άλλη πλειοψηφία.

**Logs** (στους κόμβους):

| Διακόπτης | Default | Τι κάνει |
|---|---|---|
| `raft.color` | `true` | Χρώματα ανά κατηγορία. Με `false` για logs σε αρχείο (`tee`). |
| `raft.verbose` | `false` | Περισσότερες λεπτομέρειες. Αλλάζει και με `VERBOSE on/off`. |

**Client** (στον `RaftClient`):

| Διακόπτης | Default | Ανοιχτός | Κλειστός |
|---|---|---|---|
| `client.readAnyNode` | `false` | Κάθε `GET` πάει σε τυχαίο κόμβο. Τα `PUT` πάνε πάντα στον leader. | Όλα πάνε στον leader (ακολουθεί το `leaderId` του «not the leader»). |

**Συνδυασμοί που χρησιμοποιήθηκαν στον έλεγχο linearizability:**

| Κόμβοι | Client | Τι ελέγχει | Αποτέλεσμα |
|---|---|---|---|
| defaults | defaults | Κανονική λειτουργία | linearizable |
| defaults | `readAnyNode=true` | Ότι οι followers δεν απαντούν τοπικά | linearizable |
| `readIndex=false` | `readAnyNode=true` | GET μέσω log | linearizable |
| `unsafeReads=true` | defaults | Τοπική ανάγνωση μόνο στον leader | linearizable όσο ο leader είναι σταθερός, άρα **δεν** αρκεί ως αρνητικό τεστ |
| `unsafeReads=true` | `readAnyNode=true` | **Αρνητικό τεστ** | **VIOLATION** |

**Εντολές στο terminal κάθε κόμβου** (με το `cluster.sh`: `./cluster.sh cmd <όνομα> ΕΝΤΟΛΗ`, π.χ. `./cluster.sh cmd tripoli PUT x 5`):

| Εντολή | Τι κάνει |
|---|---|
| `PUT key value` | Αποθηκεύει τιμή μέσω Raft. Σε follower προωθείται στον leader. |
| `DEL key` | Σβήνει το κλειδί μέσω Raft |
| `INCR key` | Αυξάνει έναν αριθμό κατά 1 (δείχνει αν μια εντολή εφαρμόστηκε δύο φορές) |
| `RETRY` | Ξαναστέλνει την τελευταία εντολή με το **ίδιο** `seq` (δοκιμή των sessions) |
| `GET key` | Linearizable ανάγνωση (ReadIndex ή μέσω log) |
| `LGET key` | Τοπική ανάγνωση: γρήγορη, αλλά μπορεί να είναι παλιά |
| `STATUS` / `LOG` | Κατάσταση του κόμβου / περιεχόμενο του log |
| `STATS [reset]` | Μετρήσεις του κόμβου: εκλογές, παραιτήσεις, χρόνος χωρίς leader, latency του commit |
| `BENCH [n]` / `BENCHGET [n]` | n εγγραφές / n εγγραφές και αναγνώσεις στη σειρά, με latency και throughput |
| `FAULT isolate [s]` | Απομόνωση του κόμβου (όλα τα RPC προς και από αυτόν χάνονται) |
| `FAULT drop N` | Χάνεται το N% των RPC |
| `FAULT delay MS` | Καθυστέρηση κάθε RPC προς ή από τον κόμβο. Τα εξερχόμενα ξεκινούν MS αργότερα· αν το MS ξεπερνά το deadline (300 ms), λήγουν με `DEADLINE_EXCEEDED` |
| `FAULT noreply` | Τα RPC του κόμβου φτάνουν, αλλά οι απαντήσεις προς αυτόν χάνονται |
| `FAULT partition a,b` | Διαμερισμός: ο κόμβος δεν στέλνει τίποτα στους `a` και `b`. Για πλήρη διαμερισμό το δίνεις και στις δύο πλευρές |
| `FAULT off` | Τέλος των σφαλμάτων |
| `CRASH` | Άμεσος τερματισμός της διεργασίας (σαν διακοπή ρεύματος) |
| `EVENTS` | Τα 20 τελευταία γεγονότα του κόμβου (τα ίδια που δείχνει το Timeline του dashboard) |
| `PREVOTE on/off`, `VERBOSE on/off`, `HELP` | |

**Client και έλεγχος linearizability:**

```bash
# 5 clients, 30 s, κλειδιά k0..k2, ιστορικό στο logs/history.csv
mvn -q exec:java "-Dexec.mainClass=gr.uop.ds.raft.RaftClient" "-Dexec.args=5 30 3 logs/history.csv" "-Draft.config=cluster.conf"

# έλεγχος του ιστορικού (exit code 0 = linearizable, 1 = παραβίαση)
java -cp target/classes gr.uop.ds.raft.LinearizabilityChecker logs/history.csv
```

Με `"-Dclient.readAnyNode=true"` κάθε GET πηγαίνει σε τυχαίο κόμβο και όχι στον leader. Όταν οι κόμβοι τρέχουν με `-Draft.unsafeReads=true`, αυτό είναι το αρνητικό τεστ, όπου ο checker πρέπει να βρει παραβιάσεις. Ο client διαβάζει το **ίδιο** `cluster.conf` με τους κόμβους. Κατά τη διάρκεια του run μπορείς να ρίχνεις σφάλματα από δεύτερο terminal (π.χ. `./cluster.sh crash tripoli`, `./cluster.sh cmd nafplio FAULT isolate 5`) ή από το dashboard.

---

## Γνωστοί περιορισμοί (τρέχουσα φάση)

- Τα μέλη του cluster ορίζονται στην εκκίνηση και δεν αλλάζουν όσο τρέχει (δεν υλοποιείται αλλαγή μελών).
- Τα πειράματα τρέχουν όλους τους κόμβους στο ίδιο μηχάνημα: μνήμη και CPU είναι κοινές. Χωρίς Docker, ένας νεκρός κόμβος απαντά αμέσως «connection refused». Με Docker κάθε κόμβος έχει δική του διεύθυνση, όμως όλοι μοιράζονται το ίδιο φυσικό μηχάνημα.
- Το dashboard ανοίγει μόνο από τον ίδιο υπολογιστή, επίτηδες, γιατί από εκεί γίνονται `FAULT` και `CRASH`. Χωρίς Docker το HTTP API ακούει στο `127.0.0.1`. Στο Docker ακούει σε όλες τις διευθύνσεις του container, αλλά οι θύρες εκτίθενται μόνο στο `127.0.0.1` του υπολογιστή.
- Το `cluster.sh` θέλει bash, `setsid` και `mkfifo` (Linux, ή WSL2 στα Windows). Στο macOS λείπει το `setsid`. Εκεί, και στα Windows χωρίς WSL2, οι κόμβοι ξεκινούν με Docker ή με την εκτέλεση χωρίς script.
- Με το `partition.sh`, οι κόμβοι του δεύτερου δικτύου δεν φαίνονται στο dashboard όσο κρατά η διαμέριση.
- Η πρώτη εκλογή μετά από restart ενός κόμβου είναι ~100 ms πιο αργή (ο κώδικας του gRPC τρέχει για πρώτη φορά στο JVM).
- Δεν υπάρχουν snapshots / log compaction: το `log.bin` μεγαλώνει συνέχεια και ξαναγράφεται ολόκληρο στον δίσκο.
- Το `log.bin` δεν έχει checksum (CRC), άρα μια μισογραμμένη εγγραφή δεν ανιχνεύεται.
- Οι client sessions κρατιούνται στη μνήμη και δεν λήγουν ποτέ.
- Χωρίς πλειοψηφία (2 από τους 3 ή 3 από τους 5 κόμβους σε σφάλμα) το cluster σταματά να απαντά: διαλέγει συνέπεια αντί για διαθεσιμότητα, όπως προβλέπει ο Raft.

## Επόμενα βήματα

1. Integration tests (πτώση leader, διαμέριση, restart) και CRC στο `log.bin`.
2. Ξανά οι μετρήσεις με `FAULT delay`, που από το `b7904c3` καθυστερεί και τα εξερχόμενα RPC.
3. Snapshots και log compaction.
4. Benchmarks με 3/5/7 κόμβους, ταυτόχρονους clients και αυξανόμενο φόρτο.

---

## Βιβλιογραφία

1. D. Ongaro, J. Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, USENIX ATC 2014. https://raft.github.io/raft.pdf
2. D. Ongaro, *Consensus: Bridging Theory and Practice*, PhD thesis, Stanford University, 2014. https://github.com/ongardie/dissertation
3. M. Herlihy, J. Wing, *Linearizability: A Correctness Condition for Concurrent Objects*, ACM TOPLAS 12(3), 1990.
4. J. Wing, C. Gong, *Testing and Verifying Concurrent Objects*, Journal of Parallel and Distributed Computing 17(1–2), 1993.
5. G. Lowe, *Testing for Linearizability*, Concurrency and Computation: Practice and Experience 29(4), 2017.
6. Raft Consensus Algorithm: https://raft.github.io/
7. gRPC Java: https://grpc.io/docs/languages/java/