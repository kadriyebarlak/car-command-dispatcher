package main

import (
	"context"
	"fmt"
	"os"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
)

func main() {
	ctx := context.Background()
	dbUri := "bolt://localhost:7687"
	dbUser := "neo4j"
	dbPassword := os.Getenv("NEO4J_PASSWORD")
	driver, err := neo4j.NewDriver(
		dbUri,
		neo4j.BasicAuth(dbUser, dbPassword, ""))
	if err != nil {
		panic(err)
	}
	defer driver.Close(ctx)

	err = driver.VerifyConnectivity(ctx)
	if err != nil {
		panic(err)
	}
	fmt.Println("Connection established.")

	result, err := neo4j.ExecuteQuery(ctx, driver, `
		MATCH (c:Car)-[:RECEIVED]->(cmd:Command)
		//WHERE cmd.status = 'DEAD'
		RETURN
			c.id AS carId,
			c.model AS carModel,
			cmd.id AS commandId,
			cmd.type AS commandType,
			cmd.status AS commandStatus
		`,
		nil,
		neo4j.EagerResultTransformer,
		neo4j.ExecuteQueryWithDatabase("neo4j"))
	if err != nil {
		panic(err)
	}

	// Loop through results and do something with them
	for _, record := range result.Records {
		carId, _ := record.Get("carId") // .Get() 2nd return is whether key is present
		carModel, _ := record.Get("carModel")
		commandId, _ := record.Get("commandId")
		commandType, _ := record.Get("commandType")
		commandStatus, _ := record.Get("commandStatus")

		fmt.Printf(
			"Car ID: %v | Model: %v | Command ID: %v | Type: %v | Status: %v\n",
			carId,
			carModel,
			commandId,
			commandType,
			commandStatus,
		)
		// or
		// fmt.Println(record.AsMap())  // get Record as a map
	}

	// Summary information
	fmt.Printf("The query `%v` returned %v records in %+v.\n",
		result.Summary.Query().Text(), len(result.Records),
		result.Summary.ResultAvailableAfter())
}
