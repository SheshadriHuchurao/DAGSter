"""Large GraphQL query documents for the LightSource CBOM client."""

CBOM_ACTIVE_MATERIALS_QUERY = """
query CbomRevisionActiveMaterials($id: ID!, $after: String, $first: Int!, $targetCurrency: IsoCurrency) {
  partRevision(id: $id) {
    activeMaterials(after: $after, first: $first, targetCurrency: $targetCurrency) {
      pageInfo {
        hasNextPage
        endCursor
      }
      edges {
        node {
          totalCost {
            value
            valueApproximate
            sourceCurrency
            timestamp
          }
          totalQuantity
          partRevision {
            id
            generation
            num
            name
            alias
            fileCount
            finalized
            notes
            created
            lastUpdated
            part {
              id
              externalId
              archived
            }
          }
          costType {
            __typename
            ... on PartRevisionSubcomponentCost {
              id
              costValue {
                value
                valueApproximate
                sourceCurrency
                timestamp
              }
              costWeight
              costTimelineInterval {
                id
                start
                end
              }
              subcomponent {
                id
                ord
                quantity
                childPartRevision {
                  id
                  generation
                  num
                  name
                  alias
                  created
                  lastUpdated
                  fileCount
                  finalized
                  notes
                  part {
                    id
                    externalId
                  }
                }
                parentPartRevision {
                  id
                  generation
                  num
                  name
                  part {
                    id
                    externalId
                  }
                }
              }
            }
            ... on SubcomponentActiveMaterialMultipleCost {
              weightedCost {
                value
                valueApproximate
                sourceCurrency
                timestamp
              }
              unitCosts {
                quantity
                cost {
                  id
                  costValue {
                    value
                    valueApproximate
                    sourceCurrency
                    timestamp
                  }
                  costWeight
                  costTimelineInterval {
                    id
                    start
                    end
                  }
                  subcomponent {
                    id
                    ord
                    quantity
                    childPartRevision {
                      id
                      generation
                      num
                      name
                      alias
                      created
                      lastUpdated
                      fileCount
                      finalized
                      notes
                      part {
                        id
                        externalId
                      }
                    }
                    parentPartRevision {
                      id
                      generation
                      num
                      name
                      part {
                        id
                        externalId
                      }
                    }
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}
"""

CBOM_WEIGHTED_TREE_QUERY = """
query CbomRevisionWeightedTree($id: ID!, $after: String, $first: Int!, $nodeType: SubcomponentTreeNodeType) {
  partRevision(id: $id) {
    activeSubcomponentsWeightedTreeNodes(after: $after, first: $first, nodeType: $nodeType) {
      pageInfo {
        hasNextPage
        endCursor
      }
      totalCount
      edges {
        node {
          nodeType
          quantity
          partRevision {
            id
            generation
            num
            name
            alias
            fileCount
            finalized
            notes
            created
            lastUpdated
            part {
              id
              externalId
              archived
            }
          }
        }
      }
    }
  }
}
"""
