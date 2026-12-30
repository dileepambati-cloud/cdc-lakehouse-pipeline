-- Starting data, all made up. Debezium's initial snapshot picks these rows up; after that
-- the change generator keeps the tables moving.

INSERT INTO claims_app.providers (npi, name, specialty, state)
SELECT
    (1000000000 + g * 7919)::TEXT,
    (ARRAY['Lakeside Clinic', 'Riverside Medical', 'Midtown Health', 'Northshore Care', 'Westview Family Practice'])[1 + g % 5]
        || ' #' || g,
    (ARRAY['Family Medicine', 'Internal Medicine', 'Cardiology', 'Orthopedics', 'Pediatrics', 'Radiology'])[1 + g % 6],
    (ARRAY['IL', 'TN', 'TX', 'GA', 'NY'])[1 + g % 5]
FROM generate_series(1, 30) AS g;

INSERT INTO claims_app.members (first_name, last_name, date_of_birth, line_of_business, address_line, city, state, zip_code)
SELECT
    (ARRAY['James', 'Mary', 'Robert', 'Patricia', 'Wei', 'Priya', 'Carlos', 'Aisha', 'Daniel', 'Sarah'])[1 + g % 10],
    (ARRAY['Smith', 'Garcia', 'Patel', 'Nguyen', 'Johnson', 'Lee', 'Brown', 'Davis'])[1 + (g * 7) % 8],
    DATE '1950-01-01' + ((g * 397) % 25000),
    (ARRAY['COMMERCIAL', 'COMMERCIAL', 'COMMERCIAL', 'MEDICARE', 'MEDICAID'])[1 + g % 5],
    (100 + g) || ' Main St',
    (ARRAY['Chicago', 'Memphis', 'Austin', 'Atlanta', 'Albany'])[1 + g % 5],
    (ARRAY['IL', 'TN', 'TX', 'GA', 'NY'])[1 + g % 5],
    LPAD(((g * 131) % 99999)::TEXT, 5, '0')
FROM generate_series(1, 200) AS g;

INSERT INTO claims_app.claims (member_id, provider_id, service_date, diagnosis_code, procedure_code, billed_amount)
SELECT
    1 + (g * 13) % 200,
    1 + (g * 7) % 30,
    CURRENT_DATE - (g % 365),
    (ARRAY['E11.9', 'I10', 'J06.9', 'M54.5', 'F41.1', 'Z00.00'])[1 + g % 6],
    (ARRAY['99213', '99214', '80053', '85025', '93000'])[1 + g % 5],
    ROUND((50 + (g * 37) % 3000)::NUMERIC, 2)
FROM generate_series(1, 500) AS g;
