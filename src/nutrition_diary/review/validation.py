from __future__ import annotations

from dataclasses import dataclass

from nutrition_diary.config import Settings
from nutrition_diary.schema.entry import DiaryEntry, FoodItem

MISSING_NUTRITION = "missing_nutrition"
LOW_LLM_CONFIDENCE = "low_llm_confidence"
LOW_GROUNDING_CONFIDENCE = "low_grounding_confidence"
NOT_FOOD = "not_food"
ITEM_CALORIE_SANITY = "item_calorie_sanity"
MEAL_CALORIE_SANITY = "meal_calorie_sanity"
MACRO_CALORIE_INCONSISTENT = "macro_calorie_inconsistent"
EMPTY_MEAL = "empty_meal"


@dataclass(frozen=True)
class ReviewEvaluation:
    approved: bool
    flags: list[str]
    reasons: list[str]


def _macro_calories(item: FoodItem) -> float | None:
    if item.protein_g is None or item.carbs_g is None or item.fat_g is None:
        return None
    return (item.protein_g * 4.0) + (item.carbs_g * 4.0) + (item.fat_g * 9.0)


def evaluate_item_review(item: FoodItem, settings: Settings) -> list[str]:
    flags: list[str] = []
    if item.calories is None:
        flags.append(MISSING_NUTRITION)
    if item.llm_confidence < settings.review_confidence_threshold:
        flags.append(LOW_LLM_CONFIDENCE)
    if item.grounding_match_confidence is not None and (
        item.grounding_match_confidence < settings.review_confidence_threshold
    ):
        flags.append(LOW_GROUNDING_CONFIDENCE)
    if item.calories is not None and item.calories > settings.review_max_item_calories:
        flags.append(ITEM_CALORIE_SANITY)
    if item.calories is not None:
        macro_cals = _macro_calories(item)
        if macro_cals is not None and macro_cals > 0:
            delta = abs(macro_cals - item.calories) / item.calories
            if delta > settings.review_macro_calorie_tolerance:
                flags.append(MACRO_CALORIE_INCONSISTENT)
    return flags


def evaluate_entry_review(
    entry: DiaryEntry,
    *,
    settings: Settings,
    had_not_food_photos: bool = False,
) -> ReviewEvaluation:
    flags: list[str] = []
    reasons: list[str] = []

    if not entry.items:
        flags.append(EMPTY_MEAL)
        reasons.append("No food items in meal cluster")

    if had_not_food_photos:
        flags.append(NOT_FOOD)
        reasons.append("One or more photos were classified as not food")

    total_cal = 0.0
    has_cal = False
    for item in entry.items:
        item_flags = evaluate_item_review(item, settings)
        for f in item_flags:
            if f not in flags:
                flags.append(f)
        if MISSING_NUTRITION in item_flags:
            reasons.append(f"Nutrition data unavailable for {item.name!r}")
        if LOW_LLM_CONFIDENCE in item_flags:
            reasons.append(f"Low LLM confidence for {item.name!r}")
        if LOW_GROUNDING_CONFIDENCE in item_flags:
            reasons.append(f"Low USDA match confidence for {item.name!r}")
        if item.calories is not None:
            total_cal += float(item.calories)
            has_cal = True

    if has_cal and total_cal > settings.review_max_meal_calories:
        if MEAL_CALORIE_SANITY not in flags:
            flags.append(MEAL_CALORIE_SANITY)
        reasons.append(f"Total meal calories ({total_cal:.0f}) exceed threshold")

    approved = len(flags) == 0
    return ReviewEvaluation(approved=approved, flags=flags, reasons=reasons)
