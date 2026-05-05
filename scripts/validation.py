def validate_data(df):
    
    rules = {
        "null_id": df.filter("id IS NULL").count(),
        "invalid_name": df.filter("name IS NULL").count(),
        "invalid_salary": df.filter("salary IS NULL").count(),
        "invalid_age": df.filter("age IS NULL").count(),
        "invalid_date": df.filter("date IS NULL").count(),
        "invalid_gender": df.filter("gender IS NULL").count()
    }
    
    for rule, count in rules.items():
        print(f"{rule}: {count}")
    
    return rules