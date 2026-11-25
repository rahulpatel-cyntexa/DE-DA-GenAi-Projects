%md
### Unity Catalog – Data Lineage

Unity Catalog provides a **Data Lineage** feature that helps track how data moves across tables and columns.

Using the **Lineage tab** in Catalog Explorer, we can visualize upstream and downstream dependencies. Column-level lineage helps identify which tables read a particular column and how it flows through different layers, such as Raw → Bronze → Silver → Gold.

It also tracks column transformations, even when column names change across tables.

**bronze.member.phone table's column level lineage graph**

![image_1794480313096.png](./image_1794480313096.png "image_1794480313096.png")

**bronze.claims taable lineage graph**
![image_1794480155695.png](./image_1794480155695.png "image_1794480155695.png")

