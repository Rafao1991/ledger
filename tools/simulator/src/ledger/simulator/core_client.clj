(ns ledger.simulator.core-client
  (:import (io.grpc ManagedChannelBuilder)
           (ledger.v1 CardSeed LedgerCoreGrpc SeedRequest)))

(defn assert-stubs!
  ([class-name]
   (try
     (Class/forName class-name)
     true
     (catch ClassNotFoundException e
       (throw (ex-info
               "gRPC stubs missing — run ./scripts/gen-proto.sh (LedgerCoreGrpc not on classpath)"
               {:class class-name}
               e)))))
  ([]
   (assert-stubs! "ledger.v1.LedgerCoreGrpc")))

(defn- parse-host-port
  [url]
  (let [clean (if (re-find #"^grpc" url)
                (subs url (count "grpc://"))
                url)
        last-colon (.lastIndexOf clean ":")]
    (if (pos? last-colon)
      [(subs clean 0 last-colon) (Integer/parseInt (subs clean (inc last-colon)))]
      ["localhost" 50052])))

(defn- channel [url]
  (let [[host port] (parse-host-port url)]
    (-> (ManagedChannelBuilder/forAddress host port)
        .usePlaintext
        .build)))

(defn- seed-request [body]
  (let [b (doto (SeedRequest/newBuilder)
          (.setCustomerId (:customer_id body))
          (.setAccountId (:account_id body))
          (.setBillingDay (int (:billing_day body))))]
    (doseq [c (:cards body)]
      (.addCards b (doto (CardSeed/newBuilder)
                     (.setCardId (:card_id c))
                     (.setCreditLimit (long (:credit_limit c)))
                     (.setLast4 (:last4 c))
                     (.setToken (:token c)))))
    (.build b)))

(defn seed!
  "Blocking Seed RPC. `body` is seed-body map (snake_case keys). `opts` may include :grpc-url."
  ([body] (seed! body {}))
  ([body {:keys [grpc-url]}]
   (assert-stubs!)
   (let [url (or grpc-url (System/getenv "LEDGER_CORE_GRPC_URL") "localhost:50052")
         ch (channel url)
         stub (LedgerCoreGrpc/newBlockingStub ch)]
     (try
       (let [resp (.seed stub (seed-request body))]
         (when-not (.getOk resp)
           (throw (ex-info "Seed RPC returned ok=false" {:body body})))
         true)
       (finally
         (.shutdown ch))))))
