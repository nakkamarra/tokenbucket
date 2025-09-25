# Tokenbucket

A simple token bucket.

## Example

```golang
import (
    "github.com/nakkamarra/tokenbucket"
)

func main() {
    bucket := tokenbucket.New(
        tokenbucket.WithCapacity(1000),      // Number of tokens total
        tokenbucket.WithRefillConfig(&tokenbucket.RefillConfig{
			Count: 5,                        // How many tokens to add to bucket per refill
			Rate:  1 * time.Second,          // How frequently to refill the bucket
		}),
    )
    defer bucket.Close() // clean up

    err := bucket.Consume() // take a token
    if err != nil {
        fmt.Printf("couldnt get token: %w", err)
    }
}
```