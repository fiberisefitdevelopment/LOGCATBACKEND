const Joi = require("joi");
const productionProductModel = require("../model/productionProductModel");

const DEFAULT_PRODUCTS = [
  { name: "AgVa Pro", code: "002", sortOrder: 1 },
  { name: "Oxy Plus", code: "003", sortOrder: 2 },
  { name: "Patient Monitor", code: "004", sortOrder: 3 },
  { name: "Sedation", code: "005", sortOrder: 4 },
  { name: "Emergency", code: "006", sortOrder: 5 },
  { name: "AgVa Mini", code: "007", sortOrder: 6 },
];

async function ensureDefaults() {
  const count = await productionProductModel.estimatedDocumentCount();
  if (count === 0) {
    await productionProductModel.insertMany(DEFAULT_PRODUCTS);
  }
}

function fail(res, statusCode, message) {
  return res.status(statusCode).json({
    statusCode,
    statusValue: "FAIL",
    message,
    data: [],
  });
}

const listProducts = async (req, res) => {
  try {
    await ensureDefaults();
    const data = await productionProductModel.find({}).sort({ sortOrder: 1, name: 1 });
    return res.status(200).json({
      statusCode: 200,
      statusValue: "SUCCESS",
      message: "Production products",
      data,
    });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const createProduct = async (req, res) => {
  try {
    const schema = Joi.object({
      name: Joi.string().trim().required(),
      code: Joi.string().trim().allow("").optional(),
    });
    const { error, value } = schema.validate(req.body);
    if (error) return fail(res, 400, error.details[0].message);

    const escaped = value.name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const exists = await productionProductModel.findOne({
      name: { $regex: `^${escaped}$`, $options: "i" },
    });
    if (exists) return fail(res, 409, "A product with this name already exists.");

    const last = await productionProductModel.findOne({}).sort({ sortOrder: -1 });
    const doc = await productionProductModel.create({
      name: value.name,
      code: value.code || "",
      sortOrder: last ? last.sortOrder + 1 : 1,
    });
    return res.status(201).json({
      statusCode: 201,
      statusValue: "SUCCESS",
      message: "Product added.",
      data: doc,
    });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const updateProduct = async (req, res) => {
  try {
    const schema = Joi.object({
      name: Joi.string().trim().required(),
      code: Joi.string().trim().allow("").optional(),
    });
    const { error, value } = schema.validate(req.body);
    if (error) return fail(res, 400, error.details[0].message);

    const escaped = value.name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const clash = await productionProductModel.findOne({
      _id: { $ne: req.params.id },
      name: { $regex: `^${escaped}$`, $options: "i" },
    });
    if (clash) return fail(res, 409, "A product with this name already exists.");

    const doc = await productionProductModel.findByIdAndUpdate(
      req.params.id,
      { name: value.name, code: value.code || "" },
      { new: true }
    );
    if (!doc) return fail(res, 404, "Product not found.");
    return res.status(200).json({
      statusCode: 200,
      statusValue: "SUCCESS",
      message: "Product updated.",
      data: doc,
    });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

const deleteProduct = async (req, res) => {
  try {
    const doc = await productionProductModel.findByIdAndDelete(req.params.id);
    if (!doc) return fail(res, 404, "Product not found.");
    return res.status(200).json({
      statusCode: 200,
      statusValue: "SUCCESS",
      message: "Product removed.",
      data: doc,
    });
  } catch (err) {
    return fail(res, 500, err.message);
  }
};

module.exports = {
  listProducts,
  createProduct,
  updateProduct,
  deleteProduct,
};
