package pgstore

// DatasetHasRecordsForTest reports, in a transaction, whether the dataset
// holds a record, as Describe and a binding do.
var DatasetHasRecordsForTest = datasetHasRecords

// CheckOrderForTest returns the order in which the dataset's tables are
// checked for records.
var CheckOrderForTest = checkOrder
