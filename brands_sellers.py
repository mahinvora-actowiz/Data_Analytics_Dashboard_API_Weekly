import os
import datetime
from typing import List, Optional, Dict, Any
from fastapi import APIRouter, Query, HTTPException
from motor.motor_asyncio import AsyncIOMotorClient
from dotenv import load_dotenv

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI")
DATABASE_NAME = os.getenv("DATABASE_NAME", "Data-Analytics-Dashboard")
SELLERS_COLLECTION_NAME = os.getenv("SELLERS_COLLECTION", "Sellers_Master")
BRANDS_COLLECTION_NAME = os.getenv("BRANDS_COLLECTION", "Brands_Master")

client = AsyncIOMotorClient(MONGO_URI)
db = client[DATABASE_NAME]

sellers_collection = db[SELLERS_COLLECTION_NAME]
brands_collection = db[BRANDS_COLLECTION_NAME]

brands_router = APIRouter(prefix="/brands", tags=["Brands"])
sellers_router = APIRouter(prefix="/sellers", tags=["Sellers"])

# ==============================================================================
# --- Helper Functions ---
# ==============================================================================
def normalize_category_values(category_values: Optional[List[str]]) -> List[str]:
    if category_values is None:
        return ["all"]
    cleaned = [v.strip() for v in category_values if v and v.strip()]
    return cleaned if cleaned else ["all"]

def get_price_filter_mongo(price_range: str) -> Dict[str, Any]:
    if price_range == "1=1":
        return {}
    if price_range == "1000+":
        return {"product_price": {"$gte": 1000}}
    try:
        min_val, max_val = map(int, price_range.split('-'))
        return {"product_price": {"$gte": min_val, "$lt": max_val}}
    except:
        return {}


# ==============================================================================
# --- BRANDS ENDPOINT ---
# ==============================================================================
@brands_router.get("/counts")
async def get_brands_counts(
    today_date: str = Query(..., description="Date in YYYY-MM-DD format"),
    category_level: str = Query("l1", description="Category level: l1, l2, l3, or l4"),
    category_values: Optional[List[str]] = Query(None, description="Category values to filter (comma-separated or multiple params)"),
    price_range: str = Query("1=1", description="Price range filter"),
    brand: Optional[str] = Query(None, description="Brand name filter")
):
    ALLOWED_LEVELS = ["l1", "l2", "l3", "l4"]
    if category_level not in ALLOWED_LEVELS:
        raise HTTPException(status_code=400, detail=f"Invalid category_level. Must be one of {ALLOWED_LEVELS}")

    # 1. Build the base match filter
    match_filter = {
        "scraped_date": {
            "$gte": datetime.datetime.fromisoformat(today_date),
            "$lt": datetime.datetime.fromisoformat(today_date) + datetime.timedelta(days=1)
        }
    }

    # 2. Handle Category Filtering
    norm_cat_values = normalize_category_values(category_values)
    if not any(v.lower() == "all" for v in norm_cat_values):
        match_filter[category_level] = {"$in": norm_cat_values}

    # 3. Add Price Filter
    price_filter = get_price_filter_mongo(price_range)
    if price_filter:
        match_filter.update(price_filter)

    # 4. Add Brand Filter
    if brand:
        match_filter["brand"] = {"$regex": brand, "$options": "i"}

    # 5. Build Dynamic Facet
    # We use $convert with onError: None so "N/A" or invalid strings are ignored by $avg instead of crashing
    facet_stages = {
        "total": [{"$count": "count"}],
        "by_brand": [
            {
                "$group": {
                    "_id": "$brand", 
                    "count": {"$sum": 1}, 
                    "avg_price": {
                        "$avg": {
                            "$cond": [
                                {
                                    "$gt": [
                                        {
                                            "$convert": {
                                                "input": "$product_price",
                                                "to": "double",
                                                "onError": -1,
                                                "onNull": -1
                                            }
                                        },
                                        0
                                    ]
                                },
                                {
                                    "$convert": {
                                        "input": "$product_price",
                                        "to": "double",
                                        "onError": None,
                                        "onNull": None
                                    }
                                },
                                None
                            ]
                        }
                    }
                }
            },
            {"$project": {"brand": "$_id", "product_count": "$count", "avg_price": 1, "_id": 0}},
            {"$sort": {"product_count": -1}}
        ],
        "distinct_categories": [
            {"$group": {"_id": f"${category_level}"}},
            {"$count": "count"}
        ],
        "distinct_brands": [
            {"$group": {"_id": "$brand"}},
            {"$count": "count"}
        ],
        "by_category": [
            {
                "$group": {
                    "_id": f"${category_level}", 
                    "unique_brands": {"$addToSet": "$brand"}, 
                    "product_count": {"$sum": 1}, 
                    "in_stock": {
                        "$sum": {
                            "$cond": [{"$eq": ["$is_sold_out", False]}, 1, 0]
                        }
                    },
                    "out_of_stock": {
                        "$sum": {
                            "$cond": [{"$eq": ["$is_sold_out", True]}, 1, 0]
                        }
                    },
                    "avg_price": {
                        "$avg": {
                            "$cond": [
                                {
                                    "$gt": [
                                        {
                                            "$convert": {
                                                "input": "$product_price",
                                                "to": "double",
                                                "onError": -1,
                                                "onNull": -1
                                            }
                                        },
                                        0
                                    ]
                                },
                                {
                                    "$convert": {
                                        "input": "$product_price",
                                        "to": "double",
                                        "onError": None,
                                        "onNull": None
                                    }
                                },
                                None
                            ]
                        }
                    }
                }
            },
            {"$project": {"category": "$_id", "brand_count": {"$size": "$unique_brands"}, "product_count": 1, "in_stock": 1, "out_of_stock": 1, "avg_price": 1, "_id": 0}},
            {"$sort": {"product_count": -1}}
        ]
    }
        
    pipeline = [{"$match": match_filter}, {"$facet": facet_stages}]

    # 6. Execute Query
    results = await brands_collection.aggregate(pipeline).to_list(length=1)
    facet_result = results[0] if results else {}
    
    total_count = facet_result["total"][0]["count"] if facet_result.get("total") else 0
    total_categories = facet_result["distinct_categories"][0]["count"] if facet_result.get("distinct_categories") else 0
    total_brands = facet_result["distinct_brands"][0]["count"] if facet_result.get("distinct_brands") else 0
    by_category_result = facet_result.get("by_category", [])
    
    # 7. POST-PROCESSING: Ensure explicitly requested categories with 0 count are included
    if not any(v.lower() == "all" for v in norm_cat_values):
        existing_map = {item["category"]: item for item in by_category_result}
        final_by_category = []
        for cat_val in norm_cat_values:
            if cat_val in existing_map:
                final_by_category.append(existing_map[cat_val])
            else:
                final_by_category.append({"category": cat_val, "brand_count": 0, "product_count": 0, "in_stock": 0, "out_of_stock": 0, "avg_price": 0})
        final_by_category.sort(key=lambda x: x["brand_count"], reverse=True)
        by_category_result = final_by_category

    return {
        "counts": {
            "total_products": total_count,
            "total_categories": total_categories,
            "total_brands": total_brands,  # UPDATED: Returns total distinct brands
            "by_category": by_category_result,
            "by_brand": facet_result.get("by_brand", [])
        }
    }

# ==============================================================================
# --- SELLERS ENDPOINT ---
# ==============================================================================
@sellers_router.get("/counts")
async def get_sellers_counts(
    today_date: str = Query(..., description="Date in YYYY-MM-DD format"),
    category_level: str = Query("l1", description="Category level: l1, l2, l3, or l4"),
    category_values: Optional[List[str]] = Query(None, description="Category values to filter (comma-separated or multiple params)"),
    price_range: str = Query("1=1", description="Price range filter"),
    seller: Optional[str] = Query(None, description="Seller name filter")
):
    ALLOWED_LEVELS = ["l1", "l2", "l3", "l4"]
    if category_level not in ALLOWED_LEVELS:
        raise HTTPException(status_code=400, detail=f"Invalid category_level. Must be one of {ALLOWED_LEVELS}")

    # 1. Build the base match filter
    match_filter = {
        "scraped_date": {
            "$gte": datetime.datetime.fromisoformat(today_date),
            "$lt": datetime.datetime.fromisoformat(today_date) + datetime.timedelta(days=1)
        }
    }

    # 2. Handle Category Filtering
    norm_cat_values = normalize_category_values(category_values)
    if not any(v.lower() == "all" for v in norm_cat_values):
        match_filter[category_level] = {"$in": norm_cat_values}

    # 3. Add Price Filter
    price_filter = get_price_filter_mongo(price_range)
    if price_filter:
        match_filter.update(price_filter)

    # 4. Add Seller Filter
    if seller:
        match_filter["seller"] = {"$regex": seller, "$options": "i"}

    # 5. Build Dynamic Facet
    facet_stages = {
        "total": [{"$count": "count"}],
        "by_seller": [
            {
                "$group": {
                    "_id": "$seller", 
                    "count": {"$sum": 1}, 
                    "avg_price": {
                        "$avg": {
                            "$cond": [
                                {
                                    "$gt": [
                                        {
                                            "$convert": {
                                                "input": "$product_price",
                                                "to": "double",
                                                "onError": -1,
                                                "onNull": -1
                                            }
                                        },
                                        0
                                    ]
                                },
                                {
                                    "$convert": {
                                        "input": "$product_price",
                                        "to": "double",
                                        "onError": None,
                                        "onNull": None
                                    }
                                },
                                None
                            ]
                        }
                    }
                }
            },
            {"$project": {"seller": "$_id", "product_count": "$count", "avg_price": 1, "_id": 0}},
            {"$sort": {"product_count": -1}}
        ],
        "distinct_categories": [
            {"$group": {"_id": f"${category_level}"}},
            {"$count": "count"}
        ],
        "distinct_sellers": [
            {"$group": {"_id": "$seller_id"}},
            {"$count": "count"}
        ],
        "by_category": [
            {
                "$group": {
                    "_id": f"${category_level}", 
                    "unique_sellers": {"$addToSet": "$seller_id"}, 
                    "product_count": {"$sum": 1}, 
                    "in_stock": {
                        "$sum": {
                            "$cond": [{"$eq": ["$is_sold_out", False]}, 1, 0]
                        }
                    },
                    "out_of_stock": {
                        "$sum": {
                            "$cond": [{"$eq": ["$is_sold_out", True]}, 1, 0]
                        }
                    },
                    "avg_price": {
                        "$avg": {
                            "$cond": [
                                {
                                    "$gt": [
                                        {
                                            "$convert": {
                                                "input": "$product_price",
                                                "to": "double",
                                                "onError": -1,
                                                "onNull": -1
                                            }
                                        },
                                        0
                                    ]
                                },
                                {
                                    "$convert": {
                                        "input": "$product_price",
                                        "to": "double",
                                        "onError": None,
                                        "onNull": None
                                    }
                                },
                                None
                            ]
                        }
                    }
                 }
            },
            {"$project": {"category": "$_id", "seller_count": {"$size": "$unique_sellers"}, "product_count": 1, "in_stock": 1, "out_of_stock": 1, "avg_price": 1, "_id": 0}},
            {"$sort": {"product_count": -1}}
        ]
    }

    pipeline = [{"$match": match_filter}, {"$facet": facet_stages}]

    # 6. Execute Query
    results = await sellers_collection.aggregate(pipeline).to_list(length=1)
    facet_result = results[0] if results else {}
    
    total_count = facet_result["total"][0]["count"] if facet_result.get("total") else 0
    total_categories = facet_result["distinct_categories"][0]["count"] if facet_result.get("distinct_categories") else 0
    total_sellers = facet_result["distinct_sellers"][0]["count"] if facet_result.get("distinct_sellers") else 0
    by_category_result = facet_result.get("by_category", [])
    
    # 7. POST-PROCESSING: Ensure explicitly requested categories with 0 count are included
    if not any(v.lower() == "all" for v in norm_cat_values):
        existing_map = {item["category"]: item for item in by_category_result}
        final_by_category = []
        for cat_val in norm_cat_values:
            if cat_val in existing_map:
                final_by_category.append(existing_map[cat_val])
            else:
                final_by_category.append({"category": cat_val, "seller_count": 0, "product_count": 0, "in_stock": 0, "out_of_stock": 0})
        final_by_category.sort(key=lambda x: x["seller_count"], reverse=True)
        by_category_result = final_by_category

    return {
        "counts": {
            "total_products": total_count,
            "total_categories": total_categories,
            "total_sellers": total_sellers,
            "by_category": by_category_result,
            "by_seller": facet_result.get("by_seller", [])
        }
    }