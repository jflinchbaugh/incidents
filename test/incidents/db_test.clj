(ns incidents.db-test
  (:require [incidents.core]
            [incidents.db :refer :all]
            [clojure.test :as t]
            [tick.core :as tc]
            [datahike.api :as d]
            [clojure.java.io :as io]
            [test-with-files.tools :refer [with-tmp-dir]]
            [clojure.string :as str]
            [taoensso.telemere :as log]))

(defn mem-db-config []
  (assoc db-config
         :store {:backend :memory
                 :id (java.util.UUID/randomUUID)}))

(defn delete-sqlite-files! [file-or-path]
  (let [base (str file-or-path)]
    (doseq [ext ["" "-wal" "-shm"]]
      (let [f (io/file (str base ext))]
        (when (.exists f)
          (try (.delete f) (catch Throwable _ nil)))))))

(t/deftest test-everything
  (with-db [node (mem-db-config)]
    (t/is node "the node is open")

    (load-feed! node (io/resource "incidents/feed-1.xml"))
    (t/is
      (= 1 (count (get-feeds-since node (get-last-feed-time node))))
      "feeds has a doc")

    (t/is (empty? (get-all-facts node)) "facts start empty")

    (t/is (= 1 (count (transform-facts! node))) "fact transactions")
    (t/is (= 3 (count (get-all-facts node))) "facts are loaded from staging")

    (load-feed! node (io/resource "incidents/feed-1.xml"))
    (t/is (empty? (get-feeds-since node (get-last-feed-time node)))
      "duplicate feed is not stored")

    (load-feed! node (str (io/resource "incidents/feed-2.xml")))
    (t/is (= 1 (count (get-feeds-since node (get-last-feed-time node))))
      "feeds has 1 new doc")

    (t/is (= 1 (count (transform-facts! node))) "fact transactions")
    (t/is (= 4 (count (get-all-facts node))) "facts are loaded from staging")
    (t/is (= 3 (count (get-all-active-facts node))) "active facts updated")

    (let [fact-uri (:uri (first (get-all-facts node)))]
      (with-redefs [feed-batch-size 2]
        (t/is (= 2 (count (delete-all-facts! node)))
          "evicts facts in batches"))
      (reset-facts! node)
      (t/is (empty? (get-all-facts node)) "reset clears facts")
      (t/is (nil? (d/entity (d/db node) [:incidents.fact/uri fact-uri]))
        "reset retracts fact entity")
      (t/is (= 0 (get-last-feed-time node)) "reset clears last-feed-time"))

    (t/is (= 1 (count (transform-facts! node)))
      "reprocess fact transactions in one batch")
    (t/is (= 4 (count (get-all-facts node))) "facts are reprocessed")
    (t/is (= 3 (count (get-all-active-facts node)))
      "active facts updated after batch reprocess")
    (with-redefs [feed-batch-size 1]
      (reset-facts! node)
      (t/is (= 2 (count (transform-facts! node)))
        "reprocess fact transactions across batches"))))

(t/deftest test-keys-db-mem
  (t/testing "round trip values through keys transformation"
    (t/is
     (= {:uri "021cb6cb-b2bc-405a-86d9-73376696bc14"
         :start-date #inst "2022-08-11T03:42:39.000-00:00"
         :title "Medical Emergency-Whatever"
         :incident-type :medical
         :municipality "Salisbury Township"
         :streets ["Chestnut St" "McBridge St" "Anomcer Rd"]
         :units ["Med 293 Chester" "Amb 49-2"]}
        (->>
         {:uri "021cb6cb-b2bc-405a-86d9-73376696bc14"
          :start-date #inst "2022-08-11T03:42:39.000-00:00"
          :title "Medical Emergency-Whatever"
          :incident-type :medical
          :municipality "Salisbury Township"
          :streets ["Chestnut St" "McBridge St" "Anomcer Rd"]
          :units ["Med 293 Chester" "Amb 49-2"]}
         (keys->db "incidents.feed")
         (keys->mem))))))

(t/deftest test-schema-and-deduplication
  (with-db [node (mem-db-config)]
    (t/is node "node is open")
    (t/is (:fuse-index-roots? (:config (d/db node))))
    (t/is (get-in (d/db node) [:schema :incidents.fact/active? :db/index]))
    (t/is (number? (get-in (d/db node)
                           [:ident-ref-map :incidents.feed/doc])))
    (t/is (thrown? Exception
                   (d/transact node [{:incidents.feed/unknown "x"}])))
    (t/is (put-feed! node ""))
    (t/is (nil? (put-feed! node "")))
    (t/is (= 1 (count (get-feeds-since node 0))))))

(t/deftest test-sqlite-storage
  (with-tmp-dir tmp-dir
    (let [sqlite-file (io/file tmp-dir "data.sqlite")
          sqlite-cfg (-> db-config
                         (assoc :store {:backend :jdbc
                                        :dbtype "sqlite"
                                        :dbname (str sqlite-file)
                                        :id (java.util.UUID/randomUUID)}))]
      (with-db [node sqlite-cfg]
        (t/is (put-feed! node "sqlite-persisted")))
      (t/is (.exists sqlite-file)
            "SQLite data file was created")
      (with-db [node sqlite-cfg]
        (t/is (= 1 (count (get-feeds-since node 0)))))
      (delete-sqlite-files! sqlite-file))))

(t/deftest test-last-feed-time
  (with-db [node (mem-db-config)]
    (let [now (unix-time (tc/now))
          earlier (- now 1)
          _ (put-last-feed-time! node earlier)
          _ (put-last-feed-time! node now)]
      (t/is (= now (get-last-feed-time node))))))

(t/deftest test-export-import
  (with-tmp-dir tmp-dir
    (with-db [node (mem-db-config)]
      (let [t1 (tc/instant "2022-08-11T03:40:00Z")
            t2 (tc/instant "2022-08-11T03:45:00Z")
            t3 (tc/instant "2022-08-11T03:50:00Z")
            doc-1 (slurp (io/resource "incidents/feed-1.xml"))
            doc-2 (slurp (io/resource "incidents/feed-2.xml"))
            file (str (io/file tmp-dir "feeds.edn.gz"))]
        (put-feed! node t1 doc-1)
        (put-feed! node t3 doc-2)
        (let [orig-feeds (get-feeds-since node 0)]
          (t/is (= [(str t1) (str t3)] (mapv :date orig-feeds)))
          (export-feeds! node file)
          (with-redefs [feed-batch-size 1]
            (t/is (= 2 (count (delete-all-feeds! node)))))
          (t/is (empty? (get-feeds-since node 0)))
          (t/is (nil? (d/entity
                       (d/db node)
                       [:incidents.feed/date (:date (first orig-feeds))])))
          (t/is (str/includes?
                 (with-out-str
                   (import-feeds! node file))
                 (pr-str {:importing 2 :date (str t1)})))
          (t/is (= orig-feeds (get-feeds-since node 0)))
          (delete-all-feeds! node)
          (with-open [out (-> file
                              io/output-stream
                              java.util.zip.GZIPOutputStream.
                              io/writer)]
            (binding [*out* out]
              (prn {:date (str t1) :doc doc-1})
              (prn {:date (str t2) :doc doc-1})
              (prn {:date (str t3) :doc doc-2})))
          (import-feeds! node file)
          (t/is (= orig-feeds (get-feeds-since node 0))))))))

(t/deftest test-gc
  (with-tmp-dir tmp-dir
    (let [db-dir (io/file tmp-dir "db")
          file-cfg (-> db-config
                       (assoc :store {:backend :file
                                      :path (str db-dir)
                                      :id (java.util.UUID/randomUUID)})
                       (assoc-in [:index-config :branching-factor] 8))
          ksv-count (fn []
                      (count
                       (filter
                        (fn [f] (str/ends-with? (.getName f) ".ksv"))
                        (.listFiles db-dir))))]
      (with-db [node file-cfg]
        (let [base-files (ksv-count)]
          (doseq [i (range 10)]
            (put-feed!
             node
             (tc/>> (tc/epoch) (tc/new-duration i :minutes))
             (str "feed-" i)))
          (delete-all-feeds! node)
          (gc! node {:min-age-ms 0})
          (t/is (<= (ksv-count) (+ base-files 2)))))
      (with-db [node file-cfg]
        (t/is (empty? (get-feeds-since node 0)))
        (put-feed! node
                   (tc/>> (tc/epoch) (tc/new-duration 99 :minutes))
                   "feed-after-gc")
        (t/is (= 1 (count (get-feeds-since node 0))))))))

(t/deftest test-datahike-logging
  (with-db [node (mem-db-config)]
    (t/is
     (= ""
        (with-out-str
          (d/q
           '[:find ?e :where [?e :incidents.feed/type :feed]]
           (d/db node)
           :ignored)))))
  (t/is
   (str/includes?
    (log/with-ns-filter
      #{"datahike.*"}
      (log/with-min-level
        :debug
        (with-out-str
          (with-db [node (mem-db-config)]))))
    ":datahike/connect")))

(t/deftest test-load-feed-resilience
  (with-db [node (mem-db-config)]
    (t/testing "invalid or unreachable source returns nil and does not throw"
      (t/is (nil? (load-feed!
                   node
                   "http://invalid-host-does-not-exist.example/feed")))
      (t/is (nil? (load-feed! node "non-existent-file.xml"))))
    (with-tmp-dir tmp-dir
      (t/testing "empty feed file returns nil and does not transact"
        (let [empty-file (io/file tmp-dir "empty.xml")]
          (spit empty-file "   \n  ")
          (t/is (nil? (load-feed! node empty-file)))
          (t/is (empty? (get-feeds-since node 0))
                "no empty feed was transacted"))))))

(t/deftest test-sqlite-tuning
  (with-tmp-dir tmp-dir
    (let [sqlite-file (io/file tmp-dir "tuned.sqlite")
          sqlite-cfg (-> db-config
                         (assoc :store {:backend :jdbc
                                        :dbtype "sqlite"
                                        :dbname (str sqlite-file)
                                        :id (java.util.UUID/randomUUID)}))]
      (with-db [node sqlite-cfg]
        (t/is (put-feed! node "sample-feed")))
      (let [conn (java.sql.DriverManager/getConnection
                  (sqlite-jdbc-url sqlite-file))]
        (with-open [stmt (.createStatement conn)]
          (let [get-val (fn [q]
                          (with-open [rs (.executeQuery stmt q)]
                            (.next rs)
                            (.getObject rs 1)))]
            (t/is (= 2 (.intValue (get-val "PRAGMA auto_vacuum;"))))
            (t/is (= "wal" (.toLowerCase
                            (str (get-val "PRAGMA journal_mode;")))))
            (t/is (= 1 (.intValue (get-val "PRAGMA synchronous;"))))
            (t/is (= 67108864
                     (.longValue
                      (get-val "PRAGMA journal_size_limit;"))))))
        (.close conn))
      (t/is (nil? (vacuum! sqlite-cfg)))
      (delete-sqlite-files! sqlite-file))))

(t/deftest test-sqlite-vacuum-reclaims-space
  (with-tmp-dir tmp-dir
    (let [sqlite-file (io/file tmp-dir "vacuum.sqlite")
          sqlite-cfg (-> db-config
                         (assoc :store {:backend :jdbc
                                        :dbtype "sqlite"
                                        :dbname (str sqlite-file)
                                        :id (java.util.UUID/randomUUID)})
                         (assoc-in [:index-config :branching-factor] 8))
          payload (apply str (repeat 20000 "x"))
          freelist-count
          (fn []
            (with-open [conn (java.sql.DriverManager/getConnection
                              (sqlite-jdbc-url sqlite-file))
                        stmt (.createStatement conn)
                        rs (.executeQuery stmt "PRAGMA freelist_count;")]
              (.next rs)
              (.getLong rs 1)))]
      (with-db [node sqlite-cfg]
        (doseq [i (range 100)]
          (put-feed!
           node
           (tc/>> (tc/epoch) (tc/new-duration i :minutes))
           (str payload "-" i)))
        (delete-all-feeds! node)
        (doseq [i (range 10)]
          (put-feed!
           node
           (tc/>> (tc/epoch) (tc/new-duration (+ 30 i) :minutes))
           (str "kept-" i)))
        (gc! node {:min-age-ms 0}))
      (let [size-before (.length sqlite-file)
            freelist-before (freelist-count)]
        (t/is (pos? freelist-before))
        (vacuum! sqlite-cfg)
        (let [size-after (.length sqlite-file)
              freelist-after (freelist-count)]
          (t/is (= 0 freelist-after))
          (t/is (< size-after size-before))))
      (with-db [node sqlite-cfg]
        (t/is (= 10 (count (get-feeds-since node 0))))
        (put-feed! node (tc/>> (tc/epoch) (tc/new-duration 99 :minutes)) "feed-99")
        (t/is (= 11 (count (get-feeds-since node 0)))))
      (delete-sqlite-files! sqlite-file))))

(t/deftest test-feed-unchanged-logs-date-string
  (let [t (tc/instant "2026-11-16T12:00:00Z")]
    (t/testing "put-feed! logs :feed-unchanged as a date string"
      (with-db [node (mem-db-config)]
        (put-feed! node t "same-doc")
        (let [sig (log/with-signal (put-feed! node t "same-doc"))]
          (t/is (string? (get-in sig [:data :feed-unchanged])))
          (t/is (= (str t) (get-in sig [:data :feed-unchanged]))))))
    (t/testing "changed-feeds logs :feed-unchanged as a date string"
      (let [sig (log/with-signal
                  (doall
                   (changed-feeds "same-doc"
                                  [{:date (str t) :doc "same-doc"}])))]
        (t/is (string? (get-in sig [:data :feed-unchanged])))
        (t/is (= (str t) (get-in sig [:data :feed-unchanged])))))))

(t/deftest test-notebook-datalog-queries
  (with-db [node (mem-db-config)]
    (let [old-dt (java.util.Date/from (tc/instant "2024-01-15T10:00:00Z"))
          new-dt1 (java.util.Date/from (tc/instant "2026-06-01T14:30:00Z"))
          new-dt2 (java.util.Date/from (tc/instant "2026-06-01T08:15:00Z"))
          cutoff (java.util.Date/from (tc/instant "2025-12-17T00:00:00Z"))]
      (d/transact
       node
       [{:incidents.fact/uri "u1"
         :incidents.fact/type :fact
         :incidents.fact/start-date old-dt
         :incidents.fact/title "Fire"
         :incidents.fact/municipality "Lancaster"
         :incidents.fact/streets ["King St" "Queen St"]}
        {:incidents.fact/uri "u2"
         :incidents.fact/type :fact
         :incidents.fact/start-date new-dt1
         :incidents.fact/title "Traffic"
         :incidents.fact/municipality "Manheim"
         :incidents.fact/streets ["Fruitville Pike"]}
        {:incidents.fact/uri "u3"
         :incidents.fact/type :fact
         :incidents.fact/start-date new-dt2
         :incidents.fact/title "Fire"
         :incidents.fact/municipality "Lancaster"
         :incidents.fact/streets ["Queen St" "King St"]}])
      (let [db (d/db node)
            recent (d/q '{:find [(pull ?e [:incidents.fact/start-date
                                           :incidents.fact/title])]
                          :in [$ ?cutoff]
                          :where [[?e :incidents.fact/type :fact]
                                  [?e :incidents.fact/start-date ?start]
                                  [(compare ?start ?cutoff) ?cmp]
                                  [(>= ?cmp 0)]]}
                        db
                        cutoff)
            by-date (d/q '{:find [?date (count ?e)]
                           :where [[?e :incidents.fact/type :fact]
                                   [?e :incidents.fact/start-date ?start]
                                   [(incidents.report/format-date ?start)
                                    ?date]]}
                         db)
            by-inter (d/q '{:find [?municipality ?streets (count ?e)]
                            :where [[?e :incidents.fact/type :fact]
                                    [?e :incidents.fact/start-date]
                                    [?e :incidents.fact/municipality
                                     ?municipality]
                                    [?e :incidents.fact/streets ?raw-streets]
                                    [(clojure.core/sort ?raw-streets)
                                     ?streets]]}
                          db)]
        (t/is (= 2 (count recent)))
        (t/is (= #{["2024-01-15" 1] ["2026-06-01" 2]}
                 (set by-date)))
        (t/is (= #{["Lancaster" ["King St" "Queen St"] 2]
                   ["Manheim" ["Fruitville Pike"] 1]}
                 (set by-inter)))))))
