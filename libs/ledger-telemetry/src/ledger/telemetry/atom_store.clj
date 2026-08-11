(ns ledger.telemetry.atom-store
  (:require [ledger.telemetry :as tel])
  (:import [java.util UUID]))

(defn- new-state []
  {:spans []
   :counters {}
   :durations []
   :gauges {}})

(defrecord AtomStore [state])

(extend-type AtomStore
  tel/Telemetry
  (start-span! [_ name attrs]
    {:id (str (UUID/randomUUID))
     :name name
     :start-attrs attrs})

  (end-span! [{:keys [state]} span attrs]
    (swap! state update :spans conj (assoc span :end-attrs attrs)))

  (add-event! [{:keys [state]} span event-name attrs]
    (swap! state update :spans
           (fn [spans]
             (if-let [idx (some (fn [[i s]] (when (= (:id span) (:id s)) i))
                                 (map vector (range) spans))]
               (update-in spans [idx] update :events conj {:name event-name :attrs attrs})
               spans))))

  (inc-counter! [{:keys [state]} name attrs]
    (swap! state update-in [:counters name attrs] (fnil inc 0)))

  (record-duration-ms! [{:keys [state]} name duration-ms attrs]
    (swap! state update :durations conj {:name name :duration-ms duration-ms :attrs attrs}))

  (set-gauge! [{:keys [state]} name value attrs]
    (swap! state assoc-in [:gauges name attrs] value)))

(defn create []
  (->AtomStore (atom (new-state))))

(defn spans [store]
  (:spans @(:state store)))

(defn counters [store]
  (:counters @(:state store)))

(defn durations [store]
  (:durations @(:state store)))

(defn gauges [store]
  (:gauges @(:state store)))
