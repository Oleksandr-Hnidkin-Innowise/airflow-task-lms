# Data Pipeline (Airflow, Spark, MongoDB)
## DAG 1: Data Processing
![alt text](image.png)
## DAG 2: Database Loading
![alt text](image-1.png)
## MongoDB Aggregations
### Top 5 frequently occurring comments
```
[
  {
    $group:
      {
        _id: "$content",
        count: {
          $sum: 1
        }
      }
  },
  {
    $sort:
      {
        count: -1
      }
  },
  {
    $limit:
      5
  }
]
```
### All entries where the “content” field is less than 5 characters long
```
[
  {
    $match: {
      content: {
        $type: "string"
      }
    }
  },
  {
    $match: {
      $expr: {
        $lt: [
          {
            $strLenCP: "$content"
          },
          5
        ]
      }
    }
  }
]
```
### Average rating for each day (the result should be in timestamp type)
```
[
  {
    $addFields: {
      date_converted: {
        $convert: {
          input: "$at",
          to: "date",
          onError: null
        }
      },
      score_converted: {
        $convert: {
          input: "$score",
          to: "double",
          onError: null
        }
      }
    }
  },
  {
    $match: {
      date_converted: {
        $ne: null
      },
      score_converted: {
        $ne: null
      }
    }
  },
  {
    $group: {
      _id: {
        $dateTrunc: {
          date: "$date_converted",
          unit: "day"
        }
      },
      avgRating: {
        $avg: "$score_converted"
      }
    }
  },
  {
    $sort: {
      _id: 1
    }
  }
]
```
