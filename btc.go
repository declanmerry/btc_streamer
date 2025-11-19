package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// -------------------------------------------------------
// CoingeckoResponse
// -------------------------------------------------------
// Represents the structure of the CoinGecko API response.
// This is simple JSON, but later the fetched data will be
// wrapped inside a Protobuf message before being sent to
// a real message queue.
// -------------------------------------------------------
type CoingeckoResponse struct {
	Bitcoin struct {
		USD float64 `json:"usd"`
	} `json:"bitcoin"`
}

func main() {

	// =====================================================================
	// SIMULATED QUEUE USING GO CHANNEL
	// =====================================================================
	//
	// For now we simulate asynchronous, message-based communication by
	// using a Go channel. In the real system:
	//
	//   - This would be replaced by RabbitMQ, Kafka, or AWS SQS.
	//   - Instead of sending float64 values, we would send serialized
	//     Protobuf messages.
	//
	// =====================================================================
	priceChannel := make(chan float64)

	// =====================================================================
	// PRODUCER GOROUTINE
	// =====================================================================
	//
	// This Goroutine pulls BTC price data from the API every 2 seconds.
	//
	// In the final architecture, this is what will happen inside the producer:
	//
	//   1. Fetch BTC price
	//   2. Create a protobuf struct:
	//
	//        message BTCPriceUpdate {
	//            float price = 1;
	//            int64 timestamp = 2;
	//        }
	//
	//   3. Marshal protobuf to []byte:
	//
	//        data, _ := proto.Marshal(update)
	//
	//   4. Send bytes to queue (RabbitMQ, Kafka, etc.)
	//
	// For now, we only send the float value into the channel.
	//
	// =====================================================================
	go func() {
		for {
			price, err := fetchBTCPrice()
			if err == nil {
				priceChannel <- price // send price to consumer
			} else {
				fmt.Println("Error fetching BTC price:", err)
			}
			time.Sleep(2 * time.Second)
		}
	}()

	// =====================================================================
	// CONSUMER
	// =====================================================================
	//
	// Reads data from the "queue" (channel) and processes it.
	//
	// In the protobuf-based real system:
	//
	//   - Consumer would receive a []byte payload from RabbitMQ/Kafka.
	//   - Then unmarshal:
	//
	//        var msg BTCPriceUpdate
	//        proto.Unmarshal(payload, &msg)
	//
	//   - And then write to Cassandra, Redis, etc.
	//
	// Here, we simply print the incoming values.
	//
	// =====================================================================
	for price := range priceChannel {
		fmt.Printf("BTC Price: $%.2f\n", price)
	}
}

// =====================================================================
// fetchBTCPrice
// =====================================================================
// Fetches the current BTC price from CoinGecko via HTTP.
//
// In the protobuf version of this system:
//   - The raw float64 would be wrapped inside a protobuf message.
//   - That protobuf message would be sent across service boundaries.
//   - Protobuf ensures compatibility across:
//     ✔ Go
//     ✔ Python
//     ✔ Java
//     ✔ Node.js
//     making it ideal for multi-language systems.
//
// =====================================================================
func fetchBTCPrice() (float64, error) {
	url := "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd"
	resp, err := http.Get(url)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	var data CoingeckoResponse
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return 0, err
	}

	return data.Bitcoin.USD, nil
}
