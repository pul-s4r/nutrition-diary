from __future__ import annotations

from nutrition_diary.config import Settings
from nutrition_diary.review.validation import (
    LOW_LLM_CONFIDENCE,
    MISSING_NUTRITION,
    evaluate_entry_review,
)
from nutrition_diary.schema.entry import DiaryEntry, FoodItem


def test_missing_nutrition_flags_review() -> None:
    settings = Settings()
    entry = DiaryEntry(
        entry_id="e1",
        date="2026-04-19",
        meal_type="Dinner",
        items=[
            FoodItem(
                name="soup",
                serving_size_g=300.0,
                serving_unit="g",
                serving_description="bowl",
                llm_confidence=0.9,
            )
        ],
        source_photos=[],
    )
    result = evaluate_entry_review(entry, settings=settings)
    assert not result.approved
    assert MISSING_NUTRITION in result.flags


def test_high_confidence_with_macros_auto_approves() -> None:
    settings = Settings()
    entry = DiaryEntry(
        entry_id="e2",
        date="2026-04-19",
        meal_type="Lunch",
        items=[
            FoodItem(
                name="rice",
                serving_size_g=200.0,
                serving_unit="g",
                serving_description="plate",
                llm_confidence=0.9,
                grounding_match_confidence=0.88,
                calories=200.0,
                fat_g=2.0,
                carbs_g=40.0,
                protein_g=4.0,
            )
        ],
        source_photos=[],
    )
    result = evaluate_entry_review(entry, settings=settings)
    assert result.approved
    assert LOW_LLM_CONFIDENCE not in result.flags
