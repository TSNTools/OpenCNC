package requestadapter

import tsncontracts "github.com/Kashaf14/OaaS-contracts-and-validation"

// SchemaJSON returns the schema from the shared contract package.
func SchemaJSON() []byte {
	return tsncontracts.OptimizerRequestSchemaJSON()
}
