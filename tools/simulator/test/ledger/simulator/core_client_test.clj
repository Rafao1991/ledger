(ns ledger.simulator.core-client-test
  (:require [clojure.test :refer [deftest is]]
            [ledger.simulator.core-client :as client]))

(deftest assert-stubs-explains-gen-proto
  (let [ex (try
             (client/assert-stubs! "ledger.v1.DoesNotExist")
             nil
             (catch Exception e e))]
    (is (some? ex))
    (is (re-find #"gen-proto.sh" (ex-message ex)))))

(deftest assert-stubs-succeeds-when-present
  (is (true? (client/assert-stubs! "ledger.v1.LedgerCoreGrpc"))))
