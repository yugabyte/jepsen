(ns yugabyte.append
  "Values are lists of integers. Each operation performs a transaction,
  comprised of micro-operations which are either reads of some value (returning
  the entire list) or appends (adding a single number to whatever the present
  value of the given list is). We detect cycles in these transactions using
  Jepsen's cycle-detection system."
  (:require [elle.core :as elle]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [jepsen.tests.cycle.append :as append]))

; Elle options of the append workloads, shared with their follower-reads
; variants below.
(def si-opts
  {:key-count          32
   :max-txn-length     4
   :max-writes-per-key 1024
   :anomalies          [:internal :G-nonadjacent :G1 :G-SI]
   :consistency-models [:snapshot-isolation]
   :additional-graphs  [elle/realtime-graph]})

(def rc-opts
  {:key-count          32
   :max-txn-length     4
   :max-writes-per-key 512
   :anomalies          [:G0 :G1a :G1b]
   :consistency-models [:read-committed]
   :additional-graphs  [elle/realtime-graph]})

(def sz-opts
  {:key-count          32
   :max-txn-length     4
   :max-writes-per-key 1024
   :anomalies          [:G1 :G2]
   ; :consistency-models [:strict-serializable] ; default value
   :additional-graphs  [elle/realtime-graph]})

(defn workload-si
  [opts]
  (append/test si-opts))

(defn workload-rc
  [opts]
  (append/test rc-opts))

(defn workload-serializable
  [opts]
  (append/test sz-opts))
;     (update :generator (partial gen/stagger 1/5)))

; Append-table workloads use lower limits because each key is a separate table
; and every read fetches all rows — O(n) per read instead of O(1).
(defn workload-si-table
  [opts]
  (-> (append/test {:key-count          16
                    :max-txn-length     4
                    :max-writes-per-key 128
                    :anomalies          [:internal :G-nonadjacent :G1 :G-SI]
                    :consistency-models [:snapshot-isolation]
                    :additional-graphs  [elle/realtime-graph]})))

(defn workload-rc-table
  [opts]
  (-> (append/test {:key-count          16
                    :max-txn-length     4
                    :max-writes-per-key 128
                    :anomalies          [:G0 :G1a :G1b]
                    :consistency-models [:read-committed]
                    :additional-graphs  [elle/realtime-graph]})))

(defn workload-serializable-table
  [opts]
  (-> (append/test {:key-count          16
                    :max-txn-length     4
                    :max-writes-per-key 128
                    :anomalies          [:G1 :G2]
                    :additional-graphs  [elle/realtime-graph]})))

; Follower-reads variants (YQ-4942). With :follower-reads? set, the client
; serves every read-only txn from followers (yugabyte.ysql.append/follower-read!).
; Follower reads are stale by design, so they must not be held to realtime order.
; rc-opts and si-opts prohibit no realtime anomaly (see
; elle.txn/prohibited-anomaly-types), so their variants keep the base checker;
; switch them to follower-checker if that ever changes. sz-opts does (default
; :strict-serializable), so its variant uses follower-checker.

(defn read-only-txn?
  "Whether every micro-op of a txn is a read."
  [txn]
  (every? (fn [[f]] (= :r f)) txn))

(defn follower-read-op?
  "Whether a history op is a follower read, i.e. a read-only txn."
  [op]
  (and (= :txn (:f op)) (read-only-txn? (:value op))))

(defn- elle-pass
  "An append checker over (select history), with its own Elle output directory."
  [subdirectory opts select]
  (reify checker/Checker
    (check [_ test history checker-opts]
      (checker/check (append/checker opts) test (select history)
                     (assoc checker-opts :subdirectory subdirectory)))))

(defn follower-checker
  "Two Elle passes for a follower-reads variant. Every read-only txn is a
  follower read: :strict checks the other txns with the base workload's options,
  :follower checks the full history without realtime order."
  [strict-opts follower-opts]
  (checker/compose
    {:strict   (elle-pass "strict" strict-opts (partial h/remove follower-read-op?))
     :follower (elle-pass "follower" follower-opts identity)}))

(defn workload-rc-follower
  [opts]
  (assoc (workload-rc opts) :follower-reads? true))

(defn workload-si-follower
  [opts]
  (assoc (workload-si opts) :follower-reads? true))

(defn workload-serializable-follower
  [opts]
  (assoc (workload-serializable opts)
         ; sz-opts relies on the default :strict-serializable, which implies realtime.
         :checker         (follower-checker sz-opts (-> sz-opts
                                                        (dissoc :additional-graphs)
                                                        (assoc :consistency-models [:serializable])))
         :follower-reads? true))
