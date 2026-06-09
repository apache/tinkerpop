# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

@StepClassSemantics
Feature: Orderability

  @TinyGremlin
  Scenario: g_V_values_order
    Given the modern graph
    And the traversal of
      """
      g.V().values().order()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | d[27].i |
      | d[29].i |
      | d[32].i |
      | d[35].i |
      | java |
      | java |
      | josh |
      | lop  |
      | marko |
      | peter |
      | ripple |
      | vadas  |

  @UserSuppliedVertexPropertyIds
  Scenario: g_V_properties_order
    Given the modern graph
    And the traversal of
      """
      g.V().properties().order()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | vp[marko-name->marko] |
      | vp[marko-age->d[29].i] |
      | vp[vadas-name->vadas]  |
      | vp[vadas-age->d[27].i] |
      | vp[lop-name->lop]  |
      | vp[lop-lang->java]  |
      | vp[josh-name->josh]  |
      | vp[josh-age->d[32].i] |
      | vp[ripple-name->ripple]  |
      | vp[ripple-lang->java]  |
      | vp[peter-name->peter]  |
      | vp[peter-age->d[35].i] |

  @UserSuppliedVertexPropertyIds
  Scenario: g_V_properties_order_id
    Given the modern graph
    And the traversal of
      """
      g.V().properties().order().id()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | d[0].l |
      | d[1].l |
      | d[2].l |
      | d[3].l |
      | d[4].l |
      | d[5].l |
      | d[6].l |
      | d[7].l |
      | d[8].l |
      | d[9].l |
      | d[10].l |
      | d[11].l |

  Scenario: g_E_properties_order_value
    Given the empty graph
    And the graph initializer of
      """
      g.addV("person").property("name", "alice").as("a").
        addE("self").from("a").to("a").property("weight", 0.5d).property("a", 10i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 11i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 12i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 13i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 14i).
        addE("self").from("a").to("a").property("weight", 0.2d).property("a", 15i)
      """
    And the traversal of
      """
      g.E().properties().order().value()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | d[10].i |
      | d[11].i |
      | d[12].i |
      | d[13].i |
      | d[14].i |
      | d[15].i |
      | d[0.2].d |
      | d[0.4].d |
      | d[0.4].d |
      | d[0.5].d |
      | d[1.0].d |
      | d[1.0].d |

  Scenario: g_E_properties_order_byXdescX_value
    Given the empty graph
    And the graph initializer of
      """
      g.addV("person").property("name", "alice").as("a").
        addE("self").from("a").to("a").property("weight", 0.5d).property("a", 10i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 11i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 12i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 13i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 14i).
        addE("self").from("a").to("a").property("weight", 0.2d).property("a", 15i)
      """
    And the traversal of
      """
      g.E().properties().order().by(desc).value()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | d[1.0].d |
      | d[1.0].d |
      | d[0.5].d |
      | d[0.4].d |
      | d[0.4].d |
      | d[0.2].d |
      | d[15].i |
      | d[14].i |
      | d[13].i |
      | d[12].i |
      | d[11].i |
      | d[10].i |

  Scenario: g_E_properties_order
    Given the empty graph
    And the graph initializer of
      """
      g.addV("person").property("name", "alice").as("a").
        addE("self").from("a").to("a").property("weight", 0.5d).property("a", 10i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 11i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 12i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 13i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 14i).
        addE("self").from("a").to("a").property("weight", 0.2d).property("a", 15i)
      """
    And the traversal of
      """
      g.E().properties().order()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | prop[a,d[10].i] |
      | prop[a,d[11].i] |
      | prop[a,d[12].i] |
      | prop[a,d[13].i] |
      | prop[a,d[14].i] |
      | prop[a,d[15].i] |
      | prop[weight,d[0.2].d] |
      | prop[weight,d[0.4].d] |
      | prop[weight,d[0.4].d] |
      | prop[weight,d[0.5].d] |
      | prop[weight,d[1.0].d] |
      | prop[weight,d[1.0].d] |

  Scenario: g_E_properties_order_byXdescX
    Given the empty graph
    And the graph initializer of
      """
      g.addV("person").property("name", "alice").as("a").
        addE("self").from("a").to("a").property("weight", 0.5d).property("a", 10i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 11i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 12i).
        addE("self").from("a").to("a").property("weight", 1.0d).property("a", 13i).
        addE("self").from("a").to("a").property("weight", 0.4d).property("a", 14i).
        addE("self").from("a").to("a").property("weight", 0.2d).property("a", 15i)
      """
    And the traversal of
      """
      g.E().properties().order().by(desc)
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | prop[weight,d[1.0].d] |
      | prop[weight,d[1.0].d] |
      | prop[weight,d[0.5].d] |
      | prop[weight,d[0.4].d] |
      | prop[weight,d[0.4].d] |
      | prop[weight,d[0.2].d] |
      | prop[a,d[15].i] |
      | prop[a,d[14].i] |
      | prop[a,d[13].i] |
      | prop[a,d[12].i] |
      | prop[a,d[11].i] |
      | prop[a,d[10].i] |

  @GraphComputerVerificationInjectionNotSupported
  Scenario: g_inject_order
    Given the empty graph
    And the traversal of
      """
      g.inject("zzz","foo",UUID("6100808b-62f9-42b7-957e-ed66c30f40d1"),["a","b","c","d"],1,datetime("2023-08-01T00:00:00Z"),["a","b","c"],[a:"a",b:"b"],null,2.0d,datetime("2023-01-01T00:00:00Z"),{"x","y","z"},[a:"a",b:false,c:"c"],"bar",UUID("5100808b-62f9-42b7-957e-ed66c30f40d1"),true,false,Infinity,NaN,-Infinity).order()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | null |
      | false |
      | true |
      | d[-Infinity] |
      | d[1].i |
      | d[2.0].d |
      | d[Infinity] |
      | d[NaN] |
      | dt[2023-01-01T00:00:00Z] |
      | dt[2023-08-01T00:00:00Z] |
      | bar |
      | foo |
      | zzz |
      | uuid[5100808b-62f9-42b7-957e-ed66c30f40d1] |
      | uuid[6100808b-62f9-42b7-957e-ed66c30f40d1] |
      | s[x,y,z] |
      | l[a,b,c] |
      | l[a,b,c,d] |
      | m[{"a":"a", "b":false, "c":"c"}] |
      | m[{"a":"a", "b":"b"}] |

  @GraphComputerVerificationInjectionNotSupported
  Scenario: g_inject_order_byXdescX
    Given the empty graph
    And the traversal of
      """
      g.inject("zzz","foo",UUID("6100808b-62f9-42b7-957e-ed66c30f40d1"),["a","b","c","d"],1,datetime("2023-08-01T00:00:00Z"),["a","b","c"],[a:"a",b:"b"],null,2.0d,datetime("2023-01-01T00:00:00Z"),{"x","y","z"},[a:"a",b:false,c:"c"],"bar",UUID("5100808b-62f9-42b7-957e-ed66c30f40d1"),true,false,Infinity,NaN,-Infinity).order().by(desc)
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | m[{"a":"a", "b":"b"}] |
      | m[{"a":"a", "b":false, "c":"c"}] |
      | l[a,b,c,d] |
      | l[a,b,c] |
      | s[x,y,z] |
      | uuid[6100808b-62f9-42b7-957e-ed66c30f40d1] |
      | uuid[5100808b-62f9-42b7-957e-ed66c30f40d1] |
      | zzz |
      | foo |
      | bar |
      | dt[2023-08-01T00:00:00Z] |
      | dt[2023-01-01T00:00:00Z] |
      | d[NaN] |
      | d[Infinity] |
      | d[2.0].d |
      | d[1].i |
      | d[-Infinity] |
      | true |
      | false |
      | null |

  @UserSuppliedVertexIds
  Scenario: g_V_out_out_order_byXascX
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().order().by(asc)
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | v[lop] |
      | v[ripple] |

  @UserSuppliedVertexIds
  Scenario: g_V_out_out_order_byXdescX
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().order().by(desc)
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | v[ripple] |
      | v[lop] |

  @UserSuppliedVertexIds
  Scenario: g_V_out_out_asXheadX_path_order_byXascX_selectXheadX
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().as("head").path().order().by(asc).select("head")
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | v[lop] |
      | v[ripple] |

  @UserSuppliedVertexIds
  Scenario: g_V_out_out_asXheadX_path_order_byXdescX_selectXheadX
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().as("head").path().order().by(desc).select("head")
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | v[ripple] |
      | v[lop] |

  @UserSuppliedEdgeIds
  Scenario: g_V_out_outE_order_byXascX
    Given the modern graph
    And the traversal of
      """
      g.V().out().outE().order().by(asc)
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | e[josh-created->ripple] |
      | e[josh-created->lop] |

  @UserSuppliedEdgeIds
  Scenario: g_V_out_outE_order_byXdescX
    Given the modern graph
    And the traversal of
      """
      g.V().out().outE().order().by(desc)
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | e[josh-created->lop] |
      | e[josh-created->ripple] |

  @UserSuppliedEdgeIds
  Scenario: g_V_out_outE_asXheadX_path_order_byXascX_selectXheadX
    Given the modern graph
    And the traversal of
      """
      g.V().out().outE().as("head").path().order().by(asc).select("head")
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | e[josh-created->ripple] |
      | e[josh-created->lop] |

  @UserSuppliedEdgeIds
  Scenario: g_V_out_outE_asXheadX_path_order_byXdescX_selectXheadX
    Given the modern graph
    And the traversal of
      """
      g.V().out().outE().as("head").path().order().by(desc).select("head")
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | e[josh-created->lop] |
      | e[josh-created->ripple] |

  @UserSuppliedVertexIds
  @UserSuppliedVertexPropertyIds
  Scenario: g_V_out_out_properties_asXheadX_path_order_byXascX_selectXheadX_value
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().properties().as("head").path().order().by(asc).select("head").value()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | lop |
      | java |
      | ripple |
      | java |

  @UserSuppliedVertexIds
  @UserSuppliedVertexPropertyIds
  Scenario: g_V_out_out_properties_asXheadX_path_order_byXdescX_selectXheadX_value
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().properties().as("head").path().order().by(desc).select("head").value()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | java |
      | ripple |
      | java |
      | lop |

  @UserSuppliedVertexIds
  Scenario: g_V_out_out_values_asXheadX_path_order_byXascX_selectXheadX
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().values().as("head").path().order().by(asc).select("head")
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | java |
      | lop |
      | java |
      | ripple |

  @UserSuppliedVertexIds
  Scenario: g_V_out_out_values_asXheadX_path_order_byXdescX_selectXheadX
    Given the modern graph
    And the traversal of
      """
      g.V().out().out().values().as("head").path().order().by(desc).select("head")
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | ripple |
      | java |
      | lop |
      | java |

  @GraphComputerVerificationInjectionNotSupported @DataGeometry
  Scenario: g_injectXgeometriesX_order
    Given the empty graph
    And the traversal of
      """
      g.inject(Geometry("POINT(1 2)", GEOGRAPHIC),"foo",Geometry("POINT EMPTY"),1,Geometry("POINT(1 2)"),null).order()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | null |
      | d[1].i |
      | foo |
      | geo[POINT EMPTY] |
      | geo[POINT(1 2)] |
      | geo[SRID=4326;POINT(1 2)] |

  @GraphComputerVerificationInjectionNotSupported @DataGeometry
  Scenario: g_injectXgeometriesX_order_byXdescX
    Given the empty graph
    And the traversal of
      """
      g.inject(Geometry("POINT(1 2)", GEOGRAPHIC),"foo",Geometry("POINT EMPTY"),1,Geometry("POINT(1 2)"),null).order().by(desc)
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | geo[SRID=4326;POINT(1 2)] |
      | geo[POINT(1 2)] |
      | geo[POINT EMPTY] |
      | foo |
      | d[1].i |
      | null |

  @AllowGeometryPropertyValues @DataGeometry
  Scenario: g_V_hasLabelXcustomerX_valuesXlocX_order
    Given the delivery graph
    And the traversal of
      """
      g.V().hasLabel("customer").values("loc").order()
      """
    When iterated to list
    Then the result should be ordered
      | result |
      | geo[SRID=4326;POINT(-73.9654 40.7829)] |
      | geo[SRID=4326;POINT(-73.93 40.77)] |
      | geo[SRID=4326;POINT Z (-73.9857 40.7484 86)] |
      | geo[SRID=4326;POINT Z (-74.05 40.72 12)] |
      | geo[SRID=4326;POINT Z (0.012 51.481 0)] |
