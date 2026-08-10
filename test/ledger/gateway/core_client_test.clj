(ns ledger.gateway.core-client-test
  (:require [clojure.test :refer [deftest is testing]]
            [ledger.gateway.core-client :as core]))

(defn- capture-posts
  "Runs f with http-post stubbed, returning the [path body event-id] tuples."
  [f]
  (let [calls (atom [])]
    (with-redefs [ledger.gateway.core-client/http-post
                  (fn [path body & [event-id]]
                    (swap! calls conj [path body event-id])
                    {:status 200 :body {}})]
      (f))
    @calls))

(deftest scoped-event-id-namespaces-by-account-and-command
  (is (= "acc-1:record-payment:idem-1"
         (core/scoped-event-id "acc-1" "record-payment" "idem-1"))))

(deftest scoped-event-id-is-nil-without-a-key
  (is (nil? (core/scoped-event-id "acc-1" "record-payment" nil)))
  (is (nil? (core/scoped-event-id "acc-1" "record-payment" ""))))

(deftest same-key-on-different-accounts-does-not-collide
  (is (not= (core/scoped-event-id "acc-1" "record-payment" "shared")
            (core/scoped-event-id "acc-2" "record-payment" "shared"))))

(deftest same-key-on-different-commands-does-not-collide
  (is (not= (core/scoped-event-id "acc-1" "record-payment" "shared")
            (core/scoped-event-id "acc-1" "open-dispute" "shared"))))

(deftest client-key-cannot-address-a-foreign-event-id
  (testing "replaying another account's auth event id lands in the caller's namespace"
    (let [foreign-auth-event "sim-auth-42"]
      (is (not= foreign-auth-event
                (core/scoped-event-id "acc-1" "record-payment" foreign-auth-event))))))

(deftest write-commands-forward-scoped-event-ids
  (let [calls (capture-posts
               (fn []
                 (core/record-payment "acc-1" {:card-id "card-1" :amount 100} "k")
                 (core/open-dispute "acc-1" {:card-id "card-1" :clear-id "clr-1"} "k")
                 (core/start-dispute-review "acc-1" "d1" "k")
                 (core/accept-dispute "acc-1" "d1" "k")
                 (core/reject-dispute "acc-1" "d1" "k")))
        event-ids (mapv last calls)]
    (is (= ["acc-1:record-payment:k"
            "acc-1:open-dispute:k"
            "acc-1:start-dispute-review:k"
            "acc-1:accept-dispute:k"
            "acc-1:reject-dispute:k"]
           event-ids))
    (is (= 5 (count (distinct event-ids))))))
