^{:nextjournal.clerk/visibility {:code :hide :result :hide}}
(ns incidents
  {:nextjournal.clerk/visibility {:code :fold :result :show}}
  (:require
   [nextjournal.clerk :as clerk]
   [nextjournal.clerk.viewer :as v]
   [datahike.api :as d]
   [incidents.core :refer :all]
   [incidents.db :refer :all]
   [incidents.report :refer :all]
   [clojure.string :as str]
   [tick.core :as tc]))

^{:nextjournal.clerk/visibility {:code :hide :result :hide}}
(defn cutoff-date []
  (java.util.Date/from
   (tc/instant (tc/<< (tc/now) (tc/new-duration 365 :days)))))

(clerk/table
 {::clerk/page-size 100}
 {:head ["Date" "Duration" "Title" "Municipality" "Intersection"]
  :rows (with-db [node]
          (->> (d/q '{:find [(pull ?e [:incidents.fact/start-date
                                       :incidents.fact/duration-minutes
                                       :incidents.fact/title
                                       :incidents.fact/municipality
                                       :incidents.fact/streets])]
                      :in [$ ?cutoff]
                      :where [[?e :incidents.fact/type :fact]
                              [?e :incidents.fact/start-date ?start]
                              [(compare ?start ?cutoff) ?cmp]
                              [(>= ?cmp 0)]]}
                    (d/db node)
                    (cutoff-date))
               (map first)
               (map keys->mem)
               (sort-by :start-date)
               reverse
               (map (fn [i]
                      [(format-date-time (:start-date i))
                       (or (:duration-minutes i) "-")
                       (:title i)
                       (:municipality i)
                       (clerk/html [:a
                                    {:target "_blank"
                                     :href (str (map-link (:municipality i)
                                                          (:streets i)))}
                                    (str/join " & " (:streets i))])]))))})

(clerk/plotly
 (let [fact-count (with-db [node]
                    (->> (d/q '{:find [?date (count ?e)]
                                :in [$ ?cutoff]
                                :where [[?e :incidents.fact/type :fact]
                                        [?e :incidents.fact/start-date ?start]
                                        [(compare ?start ?cutoff) ?cmp]
                                        [(>= ?cmp 0)]
                                        [(incidents.report/format-date ?start)
                                         ?date]]}
                              (d/db node)
                              (cutoff-date))
                         (sort-by first)))]
   {:data [{:x (map first fact-count)
            :y (map second fact-count)
            :type "bar"}]
    :layout {:title "Incident Count by Date"}
    :config {}}))

(clerk/plotly
 (let [fact-count (with-db [node]
                    (->> (d/q '{:find [?hour (count ?e)]
                                :in [$ ?cutoff]
                                :where [[?e :incidents.fact/type :fact]
                                        [?e :incidents.fact/start-date ?start]
                                        [(compare ?start ?cutoff) ?cmp]
                                        [(>= ?cmp 0)]
                                        [(incidents.report/format-date-part
                                          "HH" ?start)
                                         ?hour]]}
                              (d/db node)
                              (cutoff-date))
                         (sort-by first)))]
   {:data [{:x (map first fact-count)
            :y (map second fact-count)
            :type "bar"}]
    :layout {:title "Incident Count by Hour"}
    :config {}}))

(clerk/plotly
 (let [fact-count (with-db [node]
                    (->> (d/q '{:find [?day (count ?e)]
                                :in [$ ?cutoff]
                                :where [[?e :incidents.fact/type :fact]
                                        [?e :incidents.fact/start-date ?start]
                                        [(compare ?start ?cutoff) ?cmp]
                                        [(>= ?cmp 0)]
                                        [(incidents.report/format-date-part
                                          "e E" ?start)
                                         ?day]]}
                              (d/db node)
                              (cutoff-date))
                         (sort-by first)))]
   {:data [{:x (map first fact-count)
            :y (map second fact-count)
            :type "bar"}]
    :layout {:title "Incident Count by Day"}
    :config {}}))

(clerk/plotly
 (let [title-count (with-db [node]
                     (->> (d/q '{:find [?title (count ?e)]
                                 :in [$ ?cutoff]
                                 :where [[?e :incidents.fact/type :fact]
                                         [?e :incidents.fact/start-date ?start]
                                         [(compare ?start ?cutoff) ?cmp]
                                         [(>= ?cmp 0)]
                                         [?e :incidents.fact/title ?title]]}
                               (d/db node)
                               (cutoff-date))
                          (sort-by (juxt last first))
                          reverse))
       num-to-show 12
       other ["Other"
              (->> title-count (drop num-to-show) (map second) (reduce +))]
       title-count-show (concat (take num-to-show title-count) [other])]
   {:data [{:labels (map first title-count-show)
            :values (map second title-count-show)
            :type "pie"
            :sort false}]
    :layout {:title "Incident Count by Title"}
    :config {}}))

(clerk/table
 {::clerk/page-size 250}
 {:head ["Title" "Incidents"]
  :rows (with-db [node]
          (->> (d/q '{:find [?title (count ?e)]
                      :in [$ ?cutoff]
                      :where [[?e :incidents.fact/type :fact]
                              [?e :incidents.fact/start-date ?start]
                              [(compare ?start ?cutoff) ?cmp]
                              [(>= ?cmp 0)]
                              [?e :incidents.fact/title ?title]]}
                    (d/db node)
                    (cutoff-date))
               (sort-by (juxt last first))
               reverse))})

(clerk/plotly
 (let [muni-count (with-db [node]
                    (->> (d/q '{:find [?municipality (count ?e)]
                                :in [$ ?cutoff]
                                :where [[?e :incidents.fact/type :fact]
                                        [?e :incidents.fact/start-date ?start]
                                        [(compare ?start ?cutoff) ?cmp]
                                        [(>= ?cmp 0)]
                                        [?e :incidents.fact/municipality
                                         ?municipality]]}
                              (d/db node)
                              (cutoff-date))
                         (sort-by last)
                         reverse))
       show 12
       other ["Other" (->> muni-count (drop show) (map second) (reduce +))]
       muni-count-show (concat (take show muni-count) [other])]
   {:data [{:labels (map first muni-count-show)
            :values (map second muni-count-show)
            :type "pie"
            :sort false}]
    :layout {:title "Incident Count by Municipality"}
    :config {}}))

(clerk/table
 {::clerk/page-size 250}
 {:head ["Municipality" "Count"]
  :rows (with-db [node]
          (->> (d/q '{:find [?municipality (count ?e)]
                      :in [$ ?cutoff]
                      :where [[?e :incidents.fact/type :fact]
                              [?e :incidents.fact/start-date ?start]
                              [(compare ?start ?cutoff) ?cmp]
                              [(>= ?cmp 0)]
                              [?e :incidents.fact/municipality ?municipality]]}
                    (d/db node)
                    (cutoff-date))
               (sort-by last)
               reverse
               (map (fn [[municipality n]]
                      [(clerk/html [:a
                                    {:target "_blank"
                                     :href (str (map-link municipality nil))}
                                    municipality])
                       n]))))})

(clerk/table
 {::clerk/page-size 250}
 {:head ["Municipality" "Intersection" "Incidents"]
  :rows (with-db [node]
          (->> (d/q '{:find [?municipality ?streets (count ?e)]
                      :in [$ ?cutoff]
                      :where [[?e :incidents.fact/type :fact]
                              [?e :incidents.fact/start-date ?start]
                              [(compare ?start ?cutoff) ?cmp]
                              [(>= ?cmp 0)]
                              [?e :incidents.fact/municipality ?municipality]
                              [?e :incidents.fact/streets ?raw-streets]
                              [(clojure.core/sort ?raw-streets) ?streets]]}
                    (d/db node)
                    (cutoff-date))
               (sort-by last)
               reverse
               (map (fn [[municipality streets n]]
                      [municipality
                       (clerk/html
                        [:a
                         {:target "_blank"
                          :href (str (map-link municipality streets))}
                         (str/join " & " streets)])
                       n]))))})
