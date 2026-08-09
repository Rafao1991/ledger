(ns ledger.domain.projections)

(defn held
  "Sum of amounts for authorizations still open (status :open)."
  [card-facts]
  (->> card-facts
       (filter (fn [f]
                 (and (= :authorized (:fact-type f))
                      (= :open (:status f)))))
       (map :amount)
       (reduce + 0)))

(defn open-balance
  [card-facts]
  (let [sum (fn [ftype]
              (->> card-facts
                   (filter #(= ftype (:fact-type %)))
                   (map :amount)
                   (reduce + 0)))]
    (- (sum :cleared)
       (sum :dispute-credit)
       (sum :payment))))

(defn available
  [credit-limit card-facts]
  (- credit-limit (held card-facts) (open-balance card-facts)))
